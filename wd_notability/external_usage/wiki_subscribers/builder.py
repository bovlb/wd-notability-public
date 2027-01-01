#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path

from wd_notability.env_loader import load_default_env
from wd_notability.file_lock import acquire_file_lock
from wd_notability.lookup_builder_lock import (
    WIKISUB_PUBLISH_LOCK,
    acquire_lookup_builder_lock,
    release_lookup_builder_lock,
)
from wd_notability.lookup_cache import LookupCache
from wd_notability.lookup_backend import _normalize_qid_query_int_list, create_lookup_backend
from wd_notability.redis_events import publish_event_from_env
from wd_notability.replica_connection import connect_replica

load_default_env()

logger = logging.getLogger(__name__)
TOOLSDB_KEEPALIVE_SECONDS = 30
STAGING_DELETE_BATCH_SIZE = 100_000

DEFAULT_QUERY = """
SELECT DISTINCT cs_entity_id
FROM wb_changes_subscription
WHERE cs_row_id >= %s
  AND cs_row_id < %s
  AND cs_entity_id >= 'Q1' -- Q1: Universe, lower bound for item IDs
  AND cs_entity_id < 'Q:'
  AND cs_subscriber_id <> 'wikidatawiki'
"""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build the wiki-subscriber lookup cache.")
    parser.add_argument(
        "--output",
        default=None,
        help="Directory or file path used only for the cache lock",
    )
    parser.add_argument(
        "--block-size",
        type=int,
        default=100_000,
        help="Number of wb_changes_subscription rows to scan per query block",
    )
    parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=1.0,
        help="Pause between query blocks",
    )
    parser.add_argument(
        "--defaults-file",
        default=None,
        help="Toolforge replica defaults file",
    )
    parser.add_argument(
        "--database",
        default=None,
        help="Replica database name",
    )
    parser.add_argument(
        "--host",
        default=None,
        help="Replica host",
    )
    parser.add_argument(
        "--progress",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Show a tqdm progress bar while scanning blocks",
    )
    return parser.parse_args()


def _connect(args: argparse.Namespace):
    import pymysql

    host = args.host or os.getenv("REPLICADB_HOST", "wikidatawiki.analytics.db.svc.wikimedia.cloud")
    port_value = getattr(args, "port", None)
    port = int(port_value or os.getenv("REPLICADB_PORT", "3306") or 3306)
    database = args.database or os.getenv("REPLICADB_DATABASE", "wikidatawiki_p")
    return connect_replica(pymysql, host=host, port=port, database=database)


def _fetch_scalar(conn, query: str, params: tuple[int, ...] = ()) -> int:
    logger.debug("Wiki-subscriber replica SQL: %s params=%s", " ".join(query.split()), params)
    with conn.cursor() as cursor:
        cursor.execute(query, params)
        row = cursor.fetchone()
    if row is None or row[0] is None:
        return 0
    return int(row[0])


def _fetch_block(conn, start: int, end: int) -> set[str]:
    logger.debug("Wiki-subscriber replica SQL: %s params=%s", " ".join(DEFAULT_QUERY.split()), (start, end))
    with conn.cursor() as cursor:
        cursor.execute(DEFAULT_QUERY, (start, end))
        rows = cursor.fetchall()
    qids: set[str] = set()
    for (qid,) in rows:
        if isinstance(qid, bytes):
            try:
                qid = qid.decode("utf-8")
            except UnicodeDecodeError:
                continue
        if isinstance(qid, str) and len(qid) > 1 and qid[0] == "Q" and qid[1:].isdigit():
            qids.add(qid)
    return qids


def _format_duration(seconds: float) -> str:
    total_seconds = max(0, int(round(seconds)))
    minutes, secs = divmod(total_seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h {minutes}m {secs}s"
    if minutes:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


def _clear_staging(db, cursor) -> None:
    while True:
        cursor.execute("DELETE FROM wiki_subscribers_staging LIMIT %s", (STAGING_DELETE_BATCH_SIZE,))
        deleted_rows = cursor.rowcount
        db.commit()
        if deleted_rows < STAGING_DELETE_BATCH_SIZE:
            return


async def build_wikisub_cache(
    output: Path | None,
    block_size: int,
    sleep_seconds: float,
    args: argparse.Namespace,
    *,
    progress: bool = True,
) -> None:
    lock_target = output if output is not None else Path("/tmp/wd-notability/wikisub-cache")

    with acquire_file_lock(lock_target, "wikisub"):
        backend = create_lookup_backend()
        cache = LookupCache(backend=backend)
        cache.initialize()

        conn = _connect(args)
        try:
            max_row_id = _fetch_scalar(conn, "SELECT MAX(cs_row_id) FROM wb_changes_subscription")
            first_row_id = _fetch_scalar(conn, "SELECT MIN(cs_row_id) FROM wb_changes_subscription")
            if first_row_id <= 0 or first_row_id > max_row_id:
                raise RuntimeError("wb_changes_subscription is empty; no wiki-subscriber rows were found")

            block_size = max(1, block_size)
            total_blocks = (max_row_id - first_row_id) // block_size + 1
            progress_bar = None
            if progress:
                try:
                    from tqdm import tqdm
                except ImportError:
                    print("tqdm is not installed; continuing without a progress bar")
                else:
                    progress_bar = tqdm(total=total_blocks, desc="wiki-subscriber blocks")

            try:
                total_added = 0
                started = time.perf_counter()
                with backend._connect() as db:  # noqa: SLF001
                    cursor = db.cursor()
                    acquire_lookup_builder_lock(cursor, "wikisub")
                    _clear_staging(db, cursor)
                    last_toolsdb_activity = time.monotonic()
                    start = first_row_id
                    blocks_processed = 0
                    previous_block = 0

                    while start:
                        if time.monotonic() - last_toolsdb_activity >= TOOLSDB_KEEPALIVE_SECONDS:
                            cursor.execute("DO 1")
                            last_toolsdb_activity = time.monotonic()
                        block_index = (start - first_row_id) // block_size + 1
                        end = min(max_row_id + 1, first_row_id + block_index * block_size)
                        qids = _fetch_block(conn, start, end)
                        blocks_processed += 1
                        normalized_qids, dropped = _normalize_qid_query_int_list(qids)
                        if dropped:
                            logger.warning(
                                "Dropped %d invalid wiki-subscriber QID(s) from replica rows [%d, %d)",
                                dropped, start, end,
                            )
                        added = 0
                        if normalized_qids:
                            rows = [(qid,) for qid in sorted(normalized_qids)]
                            cursor.executemany(
                                """
                                INSERT INTO wiki_subscribers_staging (qid)
                                VALUES (%s)
                                ON DUPLICATE KEY UPDATE qid = qid
                                """,
                                rows,
                            )
                            db.commit()
                            last_toolsdb_activity = time.monotonic()
                            added = len(rows)
                            total_added += added
                        if sleep_seconds > 0:
                            await asyncio.sleep(sleep_seconds)
                        if progress_bar is not None:
                            progress_bar.update(block_index - previous_block)
                        previous_block = block_index
                        elapsed = time.perf_counter() - started
                        avg_per_block = elapsed / block_index
                        remaining_blocks = total_blocks - block_index
                        eta_seconds = avg_per_block * remaining_blocks
                        eta_at = datetime.now(UTC).timestamp() + eta_seconds
                        print(
                            f"[wikisub] Block {block_index}/{total_blocks}: "
                            f"{len(qids)} unique QID(s), +{added} staged, "
                            f"elapsed {_format_duration(elapsed)}, "
                            f"ETA {_format_duration(eta_seconds)} "
                            f"(around {datetime.fromtimestamp(eta_at, tz=UTC).isoformat()})"
                        )
                        if end > max_row_id:
                            break
                        start = _fetch_scalar(
                            conn,
                            """
                            SELECT cs_row_id FROM wb_changes_subscription
                            WHERE cs_row_id >= %s AND cs_row_id <= %s
                            ORDER BY cs_row_id LIMIT 1
                            """,
                            (end, max_row_id),
                        )

                    if total_added == 0:
                        raise RuntimeError("No wiki-subscriber rows were staged; keeping the live cache")
                    print(
                        f"Swapping staged wiki-subscriber rows into ToolsDB from "
                        f"{blocks_processed} block(s)"
                    )
                    acquire_lookup_builder_lock(cursor, WIKISUB_PUBLISH_LOCK)
                    cursor.execute("START TRANSACTION")
                    try:
                        cursor.execute("DELETE FROM wiki_subscribers")
                        cursor.execute(
                            """
                            INSERT INTO wiki_subscribers (qid)
                            SELECT qid
                            FROM wiki_subscribers_staging
                            ORDER BY qid
                            """
                        )
                        cursor.execute(
                            """
                            INSERT INTO lookup_state (`key`, value)
                            VALUES (%s, %s)
                            ON DUPLICATE KEY UPDATE value = VALUES(value)
                            """,
                            ("wikisub_high_water_mark", str(max_row_id)),
                        )
                        db.commit()
                    except Exception:
                        db.rollback()
                        raise
                    release_lookup_builder_lock(cursor, WIKISUB_PUBLISH_LOCK)
                    _clear_staging(db, cursor)
                    release_lookup_builder_lock(cursor, "wikisub")

                await publish_event_from_env(
                    "external", all_interested=True
                )
                print("Wrote wiki-subscriber cache to ToolsDB")
                print(f"High-water mark: {max_row_id}")
                print(f"Blocks processed: {blocks_processed}")
                print(f"Staged QIDs across blocks: {total_added}")
            finally:
                if progress_bar is not None:
                    progress_bar.close()
        finally:
            conn.close()


def main() -> None:
    args = parse_args()
    asyncio.run(
        build_wikisub_cache(
            output=Path(args.output) if args.output is not None else None,
            block_size=max(1, args.block_size),
            sleep_seconds=max(0.0, args.sleep_seconds),
            args=args,
            progress=bool(args.progress),
        )
    )


if __name__ == "__main__":
    main()


WIKI_SUBSCRIBERS_BUILDER = build_wikisub_cache
WikiSubscribersBuilder = build_wikisub_cache

__all__ = [
    "WIKI_SUBSCRIBERS_BUILDER",
    "WikiSubscribersBuilder",
    "build_wikisub_cache",
]
