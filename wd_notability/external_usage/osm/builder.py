#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import quote

import httpx
from tenacity import RetryCallState, retry, retry_if_exception, stop_after_attempt

from wd_notability.file_lock import acquire_file_lock
from wd_notability.lookup_builder_lock import (
    acquire_lookup_builder_lock,
    release_lookup_builder_lock,
)
from wd_notability.lookup_cache import LookupCache
from wd_notability.lookup_backend import create_lookup_backend
from wd_notability.redis_events import publish_event_from_env

TAGINFO_KEYS_URL = "https://taginfo.openstreetmap.org/api/4/keys/all"
TAGINFO_VALUES_URL = "https://taginfo.openstreetmap.org/api/4/key/values"
USER_AGENT = "wd-notability/1.0 (contact:User:Bovlb)"
DEFAULT_CONCURRENCY = 4
HTTP_TIMEOUT = httpx.Timeout(60.0, connect=10.0)
DB_KEEPALIVE_SECONDS = 30


def _is_retryable_failure(exc: BaseException) -> bool:
    return isinstance(exc, httpx.TransportError) or (
        isinstance(exc, httpx.HTTPStatusError)
        and exc.response is not None
        and exc.response.status_code in {429, 500, 502, 503, 504}
    )


def _retry_after_seconds(exc: BaseException) -> float | None:
    if not isinstance(exc, httpx.HTTPStatusError) or exc.response is None:
        return None

    header = exc.response.headers.get("Retry-After")
    if not header:
        return None

    value = header.strip()
    try:
        return max(0.0, float(value))
    except ValueError:
        pass

    try:
        retry_at = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None

    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)

    return max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())


def _wait_for_rate_limit(retry_state: RetryCallState) -> float:
    exc = retry_state.outcome.exception() if retry_state.outcome is not None else None
    if exc is not None:
        retry_after = _retry_after_seconds(exc)
        if retry_after is not None:
            return min(retry_after, 300.0)

    return float(min(30, max(1, 2 ** (retry_state.attempt_number - 1))))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build an OSM Taginfo QID usage table in the lookup cache."
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Directory or file path used only for the cache lock",
    )
    parser.add_argument(
        "--page-size",
        type=int,
        default=999,
        help="Taginfo rows per page",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Optional max number of accepted QID rows to process (0 = all)",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=DEFAULT_CONCURRENCY,
        help="Maximum number of OSM keys to fetch in parallel",
    )
    return parser.parse_args()


async def _fetch_keys(client: httpx.AsyncClient, page: int, page_size: int) -> list[dict]:
    return await _fetch_taginfo_page(client, TAGINFO_KEYS_URL, {
        "query": "wikidata",
        "page": page,
        "rp": page_size,
        "sortname": "key",
        "sortorder": "asc",
    })


@retry(
    retry=retry_if_exception(_is_retryable_failure),
    wait=_wait_for_rate_limit,
    stop=stop_after_attempt(6),
    reraise=True,
)
async def _fetch_taginfo_page(
    client: httpx.AsyncClient, url: str, params: dict[str, str | int],
) -> list[dict]:
    response = await client.get(url, params=params)
    response.raise_for_status()
    payload = response.json()
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, list):
        raise ValueError(f"Taginfo returned no data list for {response.url}")
    return data


def _normalize_osm_key(key: object) -> str | None:
    if not isinstance(key, str):
        return None
    key_text = key.strip()
    if not key_text:
        return None
    lowered = key_text.lower()
    if lowered == "wikidata" or lowered.endswith(":wikidata"):
        return key_text
    return None


def _taginfo_tag_url(tag_key: str, qid: str) -> str:
    return f"https://taginfo.openstreetmap.org/tags/{quote(tag_key, safe='')}={quote(qid, safe='')}"


def _normalize_osm_row(tag: str, row: dict) -> tuple[int, str, int] | None:
    qid = row.get("value")
    if not isinstance(qid, str) or len(qid) < 2 or qid[0] != "Q" or not qid[1:].isdigit():
        return None
    return (
        int(qid[1:]),
        tag,
        int(row.get("count_all", row.get("count", 0)) or 0),
    )


async def _fetch_key_batches(
    client: httpx.AsyncClient,
    tag_key: str,
    page_size: int,
) -> AsyncIterator[list[tuple[int, str, int]]]:
    page = 1
    while True:
        rows = await _fetch_taginfo_page(client, TAGINFO_VALUES_URL, {
            "key": tag_key,
            "page": page,
            "rp": page_size,
            "sortname": "value",
            "sortorder": "asc",
        })
        if not rows:
            break
        accepted_rows: list[tuple[int, str, int]] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            normalized_row = _normalize_osm_row(tag_key, row)
            if normalized_row is None:
                continue
            accepted_rows.append(normalized_row)
        if accepted_rows:
            yield accepted_rows
        page += 1


async def _keep_builder_connection_alive(cursor) -> None:
    while True:
        await asyncio.sleep(DB_KEEPALIVE_SECONDS)
        cursor.execute("DO 1")


async def _stage_osm_rows(client, db, cursor, page_size: int, limit: int, concurrency: int) -> int:
    staged_rows = 0
    async with asyncio.TaskGroup() as group:
        keepalive = group.create_task(_keep_builder_connection_alive(cursor))
        try:
            candidate_keys: dict[str, None] = {}
            key_page = 1
            while rows := await _fetch_keys(client, key_page, page_size):
                print(f"Fetched OSM Taginfo keys page {key_page} with {len(rows)} row(s)")
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    key = _normalize_osm_key(row.get("key"))
                    if key is None:
                        continue
                    count = int(row.get("count_all", row.get("count", 0)) or 0)
                    if count > 0:
                        candidate_keys[key] = None
                key_page += 1

            print(f"Filtered {len(candidate_keys)} OSM key(s) matching wikidata")
            keys = iter(candidate_keys)

            async def stage_keys() -> None:
                nonlocal staged_rows
                for tag_key in keys:
                    tag_rows = 0
                    async for page_rows in _fetch_key_batches(client, tag_key, page_size):
                        if limit > 0:
                            page_rows = page_rows[:limit - staged_rows]
                            if not page_rows:
                                return
                        cursor.executemany(
                            """
                            INSERT INTO osm_usage_staging (qid, tag, count)
                            VALUES (%s, %s, %s)
                            ON DUPLICATE KEY UPDATE count = GREATEST(count, VALUES(count))
                            """,
                            page_rows,
                        )
                        db.commit()
                        staged_rows += len(page_rows)
                        tag_rows += len(page_rows)
                        if limit > 0 and staged_rows >= limit:
                            return
                    print(f"Staged {tag_rows} OSM Taginfo row(s) for tag={tag_key}")

            workers = [
                group.create_task(stage_keys())
                for _ in range(min(max(1, concurrency), len(candidate_keys)))
            ]
            for worker in asyncio.as_completed(workers):
                await worker
                if limit > 0 and staged_rows >= limit:
                    for pending in workers:
                        pending.cancel()
                    break
        finally:
            keepalive.cancel()

    return staged_rows


async def build_osm_cache(output: Path | None, page_size: int, *, limit: int = 0, concurrency: int = DEFAULT_CONCURRENCY) -> None:
    lock_target = output if output is not None else Path(
        "/tmp/wd-notability/osm-cache")

    with acquire_file_lock(lock_target, "osm"):
        backend = create_lookup_backend()
        cache = LookupCache(backend=backend)
        cache.initialize()
        with backend._connect() as db:  # noqa: SLF001
            cursor = db.cursor()
            acquire_lookup_builder_lock(cursor, "osm")
            cursor.execute("DELETE FROM osm_usage_staging")
            db.commit()

            print(
                f"Starting OSM cache build with page_size={page_size}, "
                f"limit={limit or 'unbounded'}, concurrency={concurrency}"
            )
            async with httpx.AsyncClient(timeout=HTTP_TIMEOUT, headers={"User-Agent": USER_AGENT}) as client:
                staged_rows = await _stage_osm_rows(client, db, cursor, page_size, limit, concurrency)
            if staged_rows == 0:
                raise RuntimeError("Taginfo returned no OSM rows to publish")

            print(f"Publishing OSM cache from {staged_rows} accepted Taginfo row(s)")
            cursor.execute("START TRANSACTION")
            try:
                cursor.execute("DELETE FROM osm_usage_v2")
                cursor.execute(
                    """
                    INSERT INTO osm_usage_v2 (qid, tag, count)
                    SELECT qid, tag, count
                    FROM osm_usage_staging
                    ORDER BY qid, tag
                    """
                )
                db.commit()
            except Exception:
                db.rollback()
                raise
            cursor.execute("DELETE FROM osm_usage_staging")
            db.commit()
            release_lookup_builder_lock(cursor, "osm")
        await publish_event_from_env("external", all_interested=True)
        print(f"Wrote OSM cache to ToolsDB from {staged_rows} accepted Taginfo row(s)")


def main() -> None:
    args = parse_args()
    asyncio.run(
        build_osm_cache(
            Path(args.output) if args.output is not None else None,
            args.page_size,
            limit=max(0, args.limit),
            concurrency=max(1, args.concurrency),
        )
    )


if __name__ == "__main__":
    main()


OSM_BUILDER = build_osm_cache
OsmBuilder = build_osm_cache

__all__ = [
    "OSM_BUILDER",
    "OsmBuilder",
    "build_osm_cache",
]
