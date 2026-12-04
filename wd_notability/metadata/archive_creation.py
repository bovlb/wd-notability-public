from __future__ import annotations

import asyncio
from pathlib import Path
import time

from wd_notability.creations import CREATIONS
from wd_notability.file_lock import acquire_file_lock
from wd_notability.metadata.recent_changes import (
    CACHE,
    RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS,
    RECENT_CHANGES_WORKER_POLL_SECONDS,
    ARCHIVE_CREATION_BACKFILL_LIMIT,
    ARCHIVE_CREATION_LOOKUP_STATE_KEY,
    _initialize_recent_changes_state,
    _load_creation_cursor_state,
    _save_creation_cursor_state,
    _upsert_creation_rows,
)
from wd_notability.sql_audit import sql_audit_scope


ARCHIVE_CREATION_WORKER_LOCK_TARGET = Path(__file__).resolve().parents[2] / "data" / "archive_creation_worker"


async def _load_archive_creation_state(*, persist_bootstrap: bool = True) -> int:
    return await _load_creation_cursor_state(
        ARCHIVE_CREATION_LOOKUP_STATE_KEY,
        bootstrap_cursor=CREATIONS.bootstrap_archive_creation_cursor,
        persist_bootstrap=persist_bootstrap,
    )


async def _save_archive_creation_state(cursor_id: int | None) -> None:
    if cursor_id is None:
        return
    await _save_creation_cursor_state(ARCHIVE_CREATION_LOOKUP_STATE_KEY, cursor_id)


async def _archive_creation_queue_stats() -> dict[str, int | None]:
    cursor_id = await _load_archive_creation_state(persist_bootstrap=False)
    backlog = CREATIONS.count_archive_creation_backlog(start_ar_id=cursor_id)
    return {"archive_creation_backfill": backlog, "total": backlog}


async def queue_stats() -> dict[str, int | None]:
    return await _archive_creation_queue_stats()


async def _archive_creation_backfill_loop(*, poll_seconds: float = RECENT_CHANGES_WORKER_POLL_SECONDS) -> None:
    with sql_audit_scope(worker_name="archive_creation", task_name="archive_creation.backfill", phase="archive_creation_backfill"):
        print("Archive creation backfill initializing durable forward-fill boundary")
        await asyncio.wait_for(
            _initialize_recent_changes_state(),
            timeout=RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS,
        )
        print("Archive creation backfill loading cursor state")
        cursor_id = await asyncio.wait_for(
            _load_archive_creation_state(),
            timeout=RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS,
        )
        print(
            "Archive creation backfill starting "
            f"from ar_id<{cursor_id} (poll={poll_seconds:.1f}s)"
        )
        while True:
            run_started = time.monotonic()
            backfill_started = time.monotonic()
            rows, cursor_ar_id = await asyncio.to_thread(
                CREATIONS.fetch_creation_metadata_from_archives,
                start_ar_id=cursor_id,
                limit=ARCHIVE_CREATION_BACKFILL_LIMIT,
            )
            if cursor_ar_id is None:
                print(
                    "Archive creation backfill complete "
                    f"below ar_id<{cursor_id}"
                )
                return
            updated, creation_range = await _upsert_creation_rows(
                CACHE,
                rows,
                trace_source="archive_creation_backfill",
                emit_trace=False,
            )
            backfill_seconds = time.monotonic() - backfill_started
            await _save_archive_creation_state(cursor_ar_id)
            cursor_id = cursor_ar_id
            range_text = f", creation_range={creation_range}" if creation_range else ""
            print(
                "Archive creation backfill "
                f"processed {len(rows)} row(s), updated {updated} row(s)"
                f"{range_text}; cursor={cursor_id}; "
                f"backfill={backfill_seconds:.1f}s"
            )
            await asyncio.sleep(max(0.0, poll_seconds - (time.monotonic() - run_started)))


async def archive_creation_worker_loop(*, poll_seconds: float = RECENT_CHANGES_WORKER_POLL_SECONDS) -> None:
    with acquire_file_lock(ARCHIVE_CREATION_WORKER_LOCK_TARGET):
        await _archive_creation_backfill_loop(poll_seconds=poll_seconds)


__all__ = [
    "ARCHIVE_CREATION_BACKFILL_LIMIT",
    "ARCHIVE_CREATION_LOOKUP_STATE_KEY",
    "ARCHIVE_CREATION_WORKER_LOCK_TARGET",
    "_archive_creation_backfill_loop",
    "_archive_creation_queue_stats",
    "_load_archive_creation_state",
    "_save_archive_creation_state",
    "archive_creation_worker_loop",
    "queue_stats",
]
