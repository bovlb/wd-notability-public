from __future__ import annotations

import asyncio
import time

from wd_notability.file_lock import acquire_file_lock
from wd_notability.metadata import recent_changes as _recent_changes_mod
from wd_notability.metadata.actors import *  # noqa: F401,F403
from wd_notability.metadata.archive_creation import *  # noqa: F401,F403
from wd_notability.metadata.deletion import *  # noqa: F401,F403
from wd_notability.metadata.recent_changes import *  # noqa: F401,F403
from wd_notability.metadata.revision_creation import *  # noqa: F401,F403


async def _run_recent_changes_scan_pass(
    start_epoch: float,
    start_rc_id: int = 0,
) -> tuple[int, int, tuple[float | None, int | None, float | None, float]]:
    _recent_changes_mod.CACHE = CACHE
    _recent_changes_mod._RECENT_CHANGES_REPLICA = _RECENT_CHANGES_REPLICA
    return await _recent_changes_mod._run_recent_changes_scan_pass(start_epoch, start_rc_id)


async def _content_deletion_loop(
    *,
    poll_seconds: float = CONTENT_DELETION_WORKER_POLL_SECONDS,
    batch_size: int = CONTENT_DELETION_WORKER_BATCH_SIZE,
) -> None:
    print(
        "Recent changes monitor deletion loop starting "
        f"(batch_size={batch_size}, poll={poll_seconds:.1f}s)"
    )
    while True:
        run_started = time.monotonic()
        try:
            batch_started = time.monotonic()
            batch, source_label = await work_content_deletion_monitor_batch(batch_size=batch_size)
            batch_seconds = time.monotonic() - batch_started
            if batch:
                print(
                    "Recent changes monitor deletion backfill "
                    f"updated {len(batch)} qid(s) from {source_label}; "
                    f"backfill={batch_seconds:.1f}s"
                )
            else:
                print("Recent changes monitor deletion backfill found nothing to record")
        except Exception as exc:  # noqa: BLE001
            print(f"Recent changes monitor deletion loop failed: {exc}")
        await asyncio.sleep(max(0.0, poll_seconds - (time.monotonic() - run_started)))


async def recent_changes_worker_loop(
    *,
    poll_seconds: float = RECENT_CHANGES_WORKER_POLL_SECONDS,
) -> None:
    return await _recent_changes_mod.recent_changes_worker_loop(
        poll_seconds=poll_seconds,
    )
