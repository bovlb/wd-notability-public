from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path
from datetime import UTC, datetime, timedelta
from typing import Any

from wd_notability.evaluation_cache import CACHE
from wd_notability.file_lock import acquire_file_lock

CACHE_OBSERVABILITY_WORKER_LOCK_TARGET = Path(__file__).resolve().parents[1] / "data" / "cache_observability_worker"
CACHE_OBSERVABILITY_WORKER_RUN_INTERVAL_SECONDS = max(
    1.0,
    float(os.getenv("WD_NOTABILITY_CACHE_OBSERVABILITY_RUN_INTERVAL_SECONDS", "300")),
)
CACHE_OBSERVABILITY_SAMPLE_SECONDS = 300.0
CACHE_OBSERVABILITY_RETENTION_SECONDS = float(
    os.getenv("WD_NOTABILITY_CACHE_OBSERVABILITY_RETENTION_SECONDS", "86400")
)
CACHE_OBSERVABILITY_LOCK = asyncio.Lock()
CACHE_OBSERVABILITY_LAST_EMITTED = 0.0


async def _cache_observability_snapshot() -> dict[str, Any]:
    await CACHE.initialize()
    breakdown = await CACHE.breakdown()
    tables = breakdown.get("tables")
    tables = dict(tables) if isinstance(tables, dict) else {}
    content_summary = tables.get("content_evaluation")
    total_entries = int(content_summary.get("total", 0)) if isinstance(content_summary, dict) else 0

    cutoff = datetime.now(UTC) - timedelta(seconds=CACHE_OBSERVABILITY_SAMPLE_SECONDS)
    async with CACHE._connect() as db:
        cursor = await db.execute(
            """
            SELECT
                COUNT(*) AS total,
                COALESCE(SUM(creation_time IS NOT NULL AND creator_actor_id IS NOT NULL), 0) AS complete
            FROM creation_metadata
            """
        )
        creation_row = await cursor.fetchone()

        cursor = await db.execute("SELECT COUNT(*) FROM recent_modification")
        recent_modification_row = await cursor.fetchone()

        cursor = await db.execute("SELECT COUNT(*) FROM content_deletion_events")
        deletion_row = await cursor.fetchone()

        cursor = await db.execute(
            """
            SELECT
                COUNT(*) AS total,
                COUNT(DISTINCT qid) AS distinct_qids,
                COALESCE(SUM(wants_content = 1), 0) AS wants_content,
                COALESCE(SUM(wants_inlinks = 1), 0) AS wants_inlinks
            FROM interest
            """
        )
        interest_row = await cursor.fetchone()

        cursor = await db.execute(
            """
            SELECT
                COUNT(*) AS total,
                COALESCE(SUM(last_updated >= ?), 0) AS updated_last_five_minutes
            FROM actors
            """,
            (cutoff,),
        )
        actor_row = await cursor.fetchone()

        cursor = await db.execute(
            """
            SELECT
                worker_name,
                event_type,
                COUNT(*) AS event_count
            FROM item_trace_events
            WHERE ts >= ?
            GROUP BY worker_name, event_type
            ORDER BY worker_name ASC, event_type ASC
            """,
            (cutoff,),
        )
        item_trace_rows = await cursor.fetchall()

    if any(row is None for row in (
        creation_row,
        recent_modification_row,
        deletion_row,
        interest_row,
        actor_row,
    )):
        raise RuntimeError("cache observability table summary query returned no row")

    item_trace_total = 0
    item_trace_by_worker: dict[str, dict[str, Any]] = {}
    for worker_name, event_type, event_count in item_trace_rows:
        try:
            count_num = max(0, int(event_count))
        except (TypeError, ValueError):
            continue
        worker_key = str(worker_name)
        event_key = str(event_type)
        worker_entry = item_trace_by_worker.setdefault(
            worker_key,
            {"total": 0, "by_event_type": {}},
        )
        worker_entry["total"] = int(worker_entry["total"]) + count_num
        worker_entry["by_event_type"][event_key] = count_num
        item_trace_total += count_num

    return {
        "items": {
            "total": total_entries,
        },
        "tables": {
            **tables,
            "creation_metadata": {
                "total": int(creation_row[0] or 0),
                "complete": int(creation_row[1] or 0),
            },
            "recent_modification": {"total": int(recent_modification_row[0] or 0)},
            "content_deletion_events": {"total": int(deletion_row[0] or 0)},
            "interest": {
                "total": int(interest_row[0] or 0),
                "distinct_qids": int(interest_row[1] or 0),
                "wants_content": int(interest_row[2] or 0),
                "wants_inlinks": int(interest_row[3] or 0),
            },
            "actors": {
                "total": int(actor_row[0] or 0),
                "updated_last_five_minutes": int(actor_row[1] or 0),
            },
        },
        "item_trace_events": {
            "total": item_trace_total,
            "by_worker": item_trace_by_worker,
        },
    }


async def _emit_cache_observability() -> None:
    global CACHE_OBSERVABILITY_LAST_EMITTED

    async with CACHE_OBSERVABILITY_LOCK:
        now = time.monotonic()
        if now - CACHE_OBSERVABILITY_LAST_EMITTED < CACHE_OBSERVABILITY_SAMPLE_SECONDS:
            return
        CACHE_OBSERVABILITY_LAST_EMITTED = now

    try:
        await CACHE.observability.record_worker_snapshot(
            worker_name="cache",
            data=await _cache_observability_snapshot(),
        )
        cutoff = datetime.now(UTC) - timedelta(seconds=CACHE_OBSERVABILITY_RETENTION_SECONDS)
        await CACHE.observability.delete_worker_snapshots_before(cutoff)
    except Exception as exc:  # noqa: BLE001
        print(f"Cache observability emit failed: {exc}")


async def cache_observability_worker_loop(
    *,
    run_interval_seconds: float = CACHE_OBSERVABILITY_WORKER_RUN_INTERVAL_SECONDS,
) -> None:
    with acquire_file_lock(CACHE_OBSERVABILITY_WORKER_LOCK_TARGET):
        while True:
            run_started = time.monotonic()
            try:
                await _emit_cache_observability()
                checkpoint = await CACHE.checkpoint_wal(truncate=True)
                if checkpoint is not None:
                    busy, log_frames, checkpointed_frames = checkpoint
                    print(
                        "Cache observability checkpointed WAL: "
                        f"busy={busy}, log_frames={log_frames}, checkpointed_frames={checkpointed_frames}"
                    )
            except Exception as exc:  # noqa: BLE001
                print(f"Cache observability worker failed: {exc}")

            sleep_for = max(0.0, run_interval_seconds - (time.monotonic() - run_started))
            await asyncio.sleep(sleep_for)
