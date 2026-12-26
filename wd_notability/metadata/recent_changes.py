from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Callable
from uuid import uuid4

from wd_notability import cache_state
from wd_notability.creations import CREATIONS, CreationMetadata
from wd_notability.evaluation_cache import CACHE
from wd_notability.file_lock import acquire_file_lock
from wd_notability.item_trace import ItemTraceRecord
from wd_notability.metadata import deletion as content_deletion
from wd_notability.metadata import read as rc_read
from wd_notability.sql_audit import emit_audit_record, sql_audit_scope

if TYPE_CHECKING:
    from wd_notability.evaluation_cache import EvaluationCache


RECENT_CHANGES_WORKER_LOCK_TARGET = Path(__file__).resolve().parents[2] / "data" / "recent_changes_worker"
RECENT_CHANGES_WORKER_POLL_SECONDS = 2.0
RECENT_CHANGES_WORKER_OVERLAP_SECONDS = 5.0
RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS = float(
    os.environ.get("WD_NOTABILITY_RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS", "10.0")
)
RECENT_CHANGES_HEARTBEAT_SECONDS = float(
    os.environ.get("WD_NOTABILITY_RECENT_CHANGES_HEARTBEAT_SECONDS", "10.0")
)
REVISION_CREATION_BACKFILL_LIMIT = 2000
ARCHIVE_CREATION_BACKFILL_LIMIT = 2000
RECENT_CHANGES_REPLICA_QUERY_LIMIT = rc_read.RECENT_CHANGES_REPLICA_QUERY_LIMIT
RECENT_CHANGES_LOOKUP_STATE_KEY = rc_read.RECENT_CHANGES_LOOKUP_STATE_KEY
REVISION_CREATION_LOOKUP_STATE_KEY = "revision_creation_worker_cursor"
ARCHIVE_CREATION_LOOKUP_STATE_KEY = "archive_creation_worker_cursor"
CONTENT_DELETION_WORKER_POLL_SECONDS = 60.0
CONTENT_DELETION_WORKER_BATCH_SIZE = content_deletion.CONTENT_DELETION_LOG_BATCH_SIZE
RECENT_CHANGES_OBSERVABILITY_SAMPLE_SECONDS = 60.0
RECENT_CHANGES_SCAN_THROUGHPUT_LOCK = asyncio.Lock()
RECENT_CHANGES_SCAN_THROUGHPUT_TOTAL_PROCESSED = 0
RECENT_CHANGES_SCAN_THROUGHPUT_STARTED_AT: float | None = None
RECENT_CHANGES_OBSERVABILITY_LOCK = asyncio.Lock()
RECENT_CHANGES_OBSERVABILITY_LAST_EMITTED = 0.0

_RECENT_CHANGES_REPLICA = rc_read.RECENT_CHANGES_REPLICA
RECENT_CHANGES_AUDIT_STATE_LOCK = asyncio.Lock()
RECENT_CHANGES_AUDIT_STATE: dict[str, object] = {
    "worker": "recent_changes",
    "task": None,
    "phase": None,
    "batch_id": None,
    "status": "idle",
    "last_sql": None,
    "last_sql_call_id": None,
    "last_progress_at": None,
    "details": {},
}


def _sync_modules() -> None:
    content_deletion.CACHE = CACHE
    rc_read.RECENT_CHANGES_REPLICA = _RECENT_CHANGES_REPLICA


async def _update_recent_changes_audit_state(**fields: object) -> dict[str, object]:
    async with RECENT_CHANGES_AUDIT_STATE_LOCK:
        RECENT_CHANGES_AUDIT_STATE.update(fields)
        RECENT_CHANGES_AUDIT_STATE["last_progress_at"] = time.monotonic()
        return dict(RECENT_CHANGES_AUDIT_STATE)


async def _recent_changes_audit_snapshot() -> dict[str, object]:
    async with RECENT_CHANGES_AUDIT_STATE_LOCK:
        snapshot = dict(RECENT_CHANGES_AUDIT_STATE)
        details = snapshot.get("details")
        if isinstance(details, dict):
            snapshot["details"] = dict(details)
        return snapshot


async def _recent_changes_heartbeat_loop() -> None:
    while True:
        await asyncio.sleep(max(1.0, RECENT_CHANGES_HEARTBEAT_SECONDS))
        snapshot = await _recent_changes_audit_snapshot()
        last_progress_at = snapshot.get("last_progress_at")
        age_seconds = None
        if isinstance(last_progress_at, (int, float)):
            age_seconds = max(0.0, time.monotonic() - float(last_progress_at))
        emit_audit_record(
            {
                "ts": datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z"),
                "event": "heartbeat",
                "worker": snapshot.get("worker"),
                "task": snapshot.get("task"),
                "phase": snapshot.get("phase"),
                "batch_id": snapshot.get("batch_id"),
                "status": snapshot.get("status"),
                "age_seconds": age_seconds,
                "last_sql": snapshot.get("last_sql"),
                "last_sql_call_id": snapshot.get("last_sql_call_id"),
                "details": snapshot.get("details"),
            }
        )


def _format_iso8601_epoch(epoch_seconds: int | float | None) -> str:
    if epoch_seconds is None:
        return "unknown"
    try:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(float(epoch_seconds)))
    except (TypeError, ValueError, OverflowError):
        return "unknown"


def _format_lag_seconds(lag_seconds: float | None) -> str:
    if lag_seconds is None:
        return "unknown"
    return f"{max(0.0, lag_seconds):.1f}s"


def _creation_metadata_written_details(
    row: CreationMetadata,
    *,
    source: str,
) -> dict[str, object]:
    return {
        "committed": True,
        "source": source,
        "creator_actor_id": row.creator_actor_id,
        "creation_time": row.creation_time,
    }


def _recent_changes_written_details(revid: int, *, source: str) -> dict[str, object]:
    return {
        "committed": True,
        "source": source,
        "recent_changes_last_revid": revid,
    }


async def _record_recent_changes_trace(cache: "EvaluationCache", records: list[ItemTraceRecord]) -> None:
    trace = getattr(cache, "item_trace", None)
    if not records or not getattr(trace, "enabled", True):
        return
    await trace.record_events(records)


async def _trace_creation_rows(
    cache: "EvaluationCache",
    rows: list[CreationMetadata],
    *,
    trace_batch_id: str | None,
    trace_source: str,
) -> None:
    trace = getattr(cache, "item_trace", None)
    if not rows or not getattr(trace, "enabled", True):
        return
    await _record_recent_changes_trace(
        cache,
        [
            ItemTraceRecord(
                qid=row.qid,
                event_type="creation_metadata_written",
                worker_name="recent_changes",
                batch_id=trace_batch_id,
                details=_creation_metadata_written_details(row, source=trace_source),
            )
            for row in rows
        ],
    )


def _creation_range_from_rows(rows: list[CreationMetadata]) -> str | None:
    if not rows:
        return None
    ordered_rows = sorted(rows, key=lambda row: (row.creation_time, row.qid))
    return (
        f"{_format_iso8601_epoch(ordered_rows[0].creation_time)}.."
        f"{_format_iso8601_epoch(ordered_rows[-1].creation_time)}"
    )


async def _upsert_creation_rows(
    cache: "EvaluationCache",
    rows: list[CreationMetadata],
    *,
    trace_batch_id: str | None = None,
    trace_source: str = "recent_changes_scan",
    emit_trace: bool = True,
) -> tuple[int, str | None]:
    if not rows:
        return 0, None
    updated = await cache.upsert_creation_metadata_many(rows)
    if emit_trace:
        try:
            await _trace_creation_rows(cache, rows, trace_batch_id=trace_batch_id, trace_source=trace_source)
        except Exception as exc:  # noqa: BLE001
            print(f"Recent changes monitor creation metadata trace emit failed: {exc}")
    return updated, _creation_range_from_rows(rows)


async def _load_recent_changes_state() -> tuple[float | None, int | None, float | None]:
    _sync_modules()
    return await rc_read.load_recent_changes_state()


async def _save_recent_changes_state(
    cursor_timestamp: float | None,
    cursor_id: int | None,
    creation_timestamp: float | None,
) -> None:
    _sync_modules()
    await rc_read.save_recent_changes_state(cursor_timestamp, cursor_id, creation_timestamp)


async def _initialize_recent_changes_state(
) -> tuple[float, int | None, float | None]:
    _sync_modules()
    saved_state = await rc_read.load_recent_changes_state()
    if saved_state[0] is not None:
        return saved_state
    cursor_timestamp, cursor_id = await asyncio.to_thread(
        rc_read.RECENT_CHANGES_REPLICA.fetch_current_cursor,
    )
    return await rc_read.initialize_recent_changes_state(cursor_timestamp, cursor_id)


async def _creation_metadata_is_empty() -> bool:
    await CACHE.initialize()
    async with CACHE._connect() as db:
        cursor = await db.execute("SELECT 1 FROM creation_metadata LIMIT 1")
        row = await cursor.fetchone()
    return row is None


async def _load_creation_cursor_state(
    state_key: str,
    *,
    bootstrap_cursor: Callable[[], int],
    persist_bootstrap: bool = True,
) -> int:
    async def initialize_cursor(reason: str) -> int:
        cursor_id = await asyncio.to_thread(bootstrap_cursor)
        if cursor_id <= 0:
            raise RuntimeError(f"Creation backfill bootstrap cursor was invalid for {state_key}")
        if persist_bootstrap:
            await cache_state.set_descending_cursor_state(CACHE, state_key, cursor_id)
        persistence = "persisted" if persist_bootstrap else "not persisted"
        print(f"{reason}; initialized {state_key}={cursor_id} ({persistence})")
        return cursor_id

    print(f"Creation backfill loading {state_key} cursor state")
    payload = await cache_state.get_lookup_state(CACHE, state_key)
    if not payload:
        return await initialize_cursor("Creation backfill cursor state missing")
    try:
        data = json.loads(payload)
    except (TypeError, ValueError):
        return await initialize_cursor("Creation backfill cursor state invalid")
    if not isinstance(data, dict):
        return await initialize_cursor("Creation backfill cursor state was not a mapping")
    cursor_value = data.get("cursor_id")
    try:
        cursor_id = int(cursor_value)
    except (TypeError, ValueError):
        return await initialize_cursor("Creation backfill cursor state cursor_id was invalid")
    if cursor_id <= 0:
        return await initialize_cursor("Creation backfill cursor state cursor_id was non-positive")
    if await _creation_metadata_is_empty():
        return await initialize_cursor("Creation metadata table is empty")
    print(
        "Loaded creation backfill cursor state "
        f"{state_key}={cursor_id}"
    )
    return cursor_id


async def _save_creation_cursor_state(state_key: str, cursor_id: int | None) -> None:
    if cursor_id is None:
        return
    await cache_state.set_descending_cursor_state(CACHE, state_key, int(cursor_id))


async def count_recent_changes_backlog() -> int | None:
    _sync_modules()
    return await rc_read.count_recent_changes_backlog()


async def _scan_queue_stats() -> dict[str, int | None]:
    rc_backlog = await count_recent_changes_backlog()
    return {"recent_changes": rc_backlog, "total": rc_backlog}


async def _deletion_queue_stats() -> dict[str, int | None]:
    deletion_backfill = await content_deletion.count_content_deletion_log_candidates()
    return {"deletion_backfill": deletion_backfill, "total": deletion_backfill}


async def queue_stats() -> dict[str, int | None]:
    rc_queue = await _scan_queue_stats()
    deletion_queue = await _deletion_queue_stats()
    rc_backlog = rc_queue["recent_changes"]
    deletion_backfill = deletion_queue["deletion_backfill"]
    total = None if rc_backlog is None else rc_backlog + deletion_backfill
    return {
        "recent_changes": rc_backlog,
        "deletion_backfill": deletion_backfill,
        "total": total,
    }


async def _record_scan_throughput(processed_count: int) -> None:
    global RECENT_CHANGES_SCAN_THROUGHPUT_TOTAL_PROCESSED
    global RECENT_CHANGES_SCAN_THROUGHPUT_STARTED_AT
    if processed_count <= 0:
        return
    now = asyncio.get_running_loop().time()
    async with RECENT_CHANGES_SCAN_THROUGHPUT_LOCK:
        if RECENT_CHANGES_SCAN_THROUGHPUT_STARTED_AT is None:
            RECENT_CHANGES_SCAN_THROUGHPUT_STARTED_AT = now
        RECENT_CHANGES_SCAN_THROUGHPUT_TOTAL_PROCESSED += processed_count


async def _throughput_snapshot(
    *,
    lock: asyncio.Lock,
    started_at_ref: str,
    total_processed_ref: str,
) -> dict[str, float | int | None]:
    async with lock:
        started_at = globals()[started_at_ref]
        total_processed = globals()[total_processed_ref]
    now = asyncio.get_running_loop().time()
    elapsed = max(0.0, now - started_at) if started_at is not None else 0.0
    rate = total_processed / elapsed if elapsed > 0 else 0.0
    return {
        "total_processed": total_processed,
        "started_at": started_at,
        "elapsed_seconds": elapsed,
        "rate_per_second": rate,
    }


async def _scan_throughput_snapshot() -> dict[str, float | int | None]:
    return await _throughput_snapshot(
        lock=RECENT_CHANGES_SCAN_THROUGHPUT_LOCK,
        started_at_ref="RECENT_CHANGES_SCAN_THROUGHPUT_STARTED_AT",
        total_processed_ref="RECENT_CHANGES_SCAN_THROUGHPUT_TOTAL_PROCESSED",
    )


async def _emit_recent_changes_observability(
    *,
    worker_name: str,
    queue: dict[str, int | None],
    throughput: dict[str, float | int | None],
) -> None:
    global RECENT_CHANGES_OBSERVABILITY_LAST_EMITTED
    async with RECENT_CHANGES_OBSERVABILITY_LOCK:
        now = time.monotonic()
        if now - RECENT_CHANGES_OBSERVABILITY_LAST_EMITTED < RECENT_CHANGES_OBSERVABILITY_SAMPLE_SECONDS:
            return
        RECENT_CHANGES_OBSERVABILITY_LAST_EMITTED = now
    try:
        await CACHE.observability.record_worker_snapshot(
            worker_name=worker_name,
            data={"queue": queue, "throughput": throughput},
        )
    except Exception as exc:  # noqa: BLE001
        print(f"Recent changes observability emit failed for {worker_name}: {exc}")


def _advance_recent_changes_scan_cursor(
    *,
    latest_seen: float | None,
    latest_rc_id: int | None,
    current_start_epoch: float,
) -> tuple[float, int]:
    if latest_seen is None:
        return current_start_epoch, 0

    next_start_epoch = max(0.0, latest_seen - RECENT_CHANGES_WORKER_OVERLAP_SECONDS)
    start_epoch = next_start_epoch
    if start_epoch >= latest_seen:
        return start_epoch, max(0, latest_rc_id or 0)
    return start_epoch, 0


async def _run_recent_changes_scan_pass(
    start_epoch: float,
    start_rc_id: int = 0,
) -> tuple[int, int, tuple[float | None, int | None, float | None, float]]:
    _sync_modules()
    return await _run_recent_changes_scan_pass_impl(CACHE, start_epoch, start_rc_id)


async def _run_recent_changes_scan_pass_impl(
    cache: "EvaluationCache",
    start_epoch: float,
    start_rc_id: int = 0,
) -> tuple[int, int, tuple[float | None, int | None, float | None, float]]:
    trace_batch_id = str(uuid4())
    latest_seen = start_epoch
    latest_creation_seen: float | None = None
    qid_to_revid: dict[str, int] = {}
    creation_rows: dict[str, CreationMetadata] = {}
    cursor_timestamp = start_epoch
    cursor_id = start_rc_id
    total_fetched = 0

    with sql_audit_scope(
        worker_name="recent_changes",
        task_name="recent_changes.scan",
        batch_id=trace_batch_id,
        phase="scan_pass",
    ):
        while True:
            replica_config = getattr(rc_read.RECENT_CHANGES_REPLICA, "_config", None)
            replica_enabled = bool(getattr(replica_config, "enabled", True))
            replica_call_id = f"recent-changes-{time.monotonic_ns()}"
            print(
                "Recent changes monitor fetch starting: "
                f"start_epoch={_format_iso8601_epoch(cursor_timestamp)}, "
                f"start_rc_id={cursor_id}, "
                f"limit={replica_enabled and 1000 or 0}"
            )
            await _update_recent_changes_audit_state(
                task="recent_changes.scan",
                phase="fetch_recent_changes",
                batch_id=trace_batch_id,
                status="running",
                last_sql="recentchanges recent changes replica fetch",
                last_sql_call_id=replica_call_id,
                details={
                    "start_epoch": _format_iso8601_epoch(cursor_timestamp),
                    "start_rc_id": cursor_id,
                    "limit": 1000,
                },
            )
            changes, last_cursor = await asyncio.to_thread(
                rc_read.RECENT_CHANGES_REPLICA.fetch_recent_changes,
                start_epoch=cursor_timestamp,
                start_rc_id=cursor_id,
                limit=1000,
                audit_call_id=replica_call_id,
            )
            await _update_recent_changes_audit_state(
                task="recent_changes.scan",
                phase="fetch_recent_changes",
                batch_id=trace_batch_id,
                status="running",
                last_sql="recentchanges recent changes replica fetch",
                last_sql_call_id=replica_call_id,
                details={
                    "entries": len(changes),
                    "last_cursor": _format_iso8601_epoch(last_cursor[0]) if last_cursor[0] is not None else "unknown",
                    "last_rc_id": last_cursor[1],
                },
            )
            print(
                "Recent changes monitor fetch finished: "
                f"entries={len(changes)}, "
                f"last_cursor={_format_iso8601_epoch(last_cursor[0]) if last_cursor[0] is not None else 'unknown'}, "
                f"last_rc_id={last_cursor[1]}"
            )
            total_fetched += len(changes)
            if last_cursor[0] is not None:
                cursor_timestamp, cursor_id = last_cursor[0], last_cursor[1] or 0
            for change in changes:
                if not isinstance(change, dict):
                    continue
                title = change.get("title")
                qid = title if isinstance(title, str) and title.startswith("Q") and title[1:].isdigit() else None
                revid = change.get("revid")
                rc_source = change.get("rc_source")
                timestamp = rc_read._parse_replica_timestamp(change.get("timestamp"))
                creator_actor_id = change.get("creator_actor_id")
                creator_actor_id_num = creator_actor_id if isinstance(creator_actor_id, int) else None
                old_revid = change.get("old_revid")
                old_revid_num = old_revid if isinstance(old_revid, int) else None
                if qid is None or not isinstance(revid, int):
                    continue
                if timestamp is not None:
                    latest_seen = max(latest_seen, timestamp)
                previous = qid_to_revid.get(qid)
                if previous is None or revid > previous:
                    qid_to_revid[qid] = revid
                if (
                    timestamp is not None
                    and creator_actor_id_num is not None
                    and (old_revid_num == 0 or (isinstance(rc_source, str) and rc_source == "mw.new"))
                    and qid not in creation_rows
                ):
                    creation_rows[qid] = CreationMetadata(
                        qid=qid,
                        creator_actor_id=creator_actor_id_num,
                        creation_time=int(timestamp),
                    )
                    latest_creation_seen = max(latest_creation_seen, timestamp) if latest_creation_seen is not None else timestamp

            if len(changes) < 1000 or last_cursor[0] is None:
                break

        updated = 0
        creation_updated = 0
        if qid_to_revid:
            await _update_recent_changes_audit_state(
                task="recent_changes.scan",
                phase="update_recent_changes_last_revids",
                batch_id=trace_batch_id,
                status="running",
                details={"changed_rows": len(qid_to_revid)},
            )
            updated = await cache.update_recent_changes_last_revids(qid_to_revid)
            try:
                await _record_recent_changes_trace(
                    cache,
                    [
                        ItemTraceRecord(
                            qid=qid,
                            event_type="recent_changes_written",
                            worker_name="recent_changes",
                            batch_id=trace_batch_id,
                            details=_recent_changes_written_details(revid, source="recent_changes_scan"),
                        )
                        for qid, revid in qid_to_revid.items()
                    ],
                )
            except Exception as exc:  # noqa: BLE001
                print(f"Recent changes monitor recent-changes trace emit failed: {exc}")
        if creation_rows:
            await _update_recent_changes_audit_state(
                task="recent_changes.scan",
                phase="upsert_creation_rows",
                batch_id=trace_batch_id,
                status="running",
                details={"changed_rows": len(creation_rows)},
            )
            creation_updated, _creation_range = await _upsert_creation_rows(
                cache,
                list(creation_rows.values()),
                trace_batch_id=trace_batch_id,
                trace_source="recent_changes_scan",
            )

        await _update_recent_changes_audit_state(
            task="recent_changes.scan",
            phase="scan_pass_complete",
            batch_id=trace_batch_id,
            status="idle",
            details={"total_fetched": total_fetched, "updated": updated, "creation_updated": creation_updated},
        )

        return updated, creation_updated, (latest_seen, cursor_id, latest_creation_seen, start_epoch)


async def _recent_changes_scan_loop(
    *,
    poll_seconds: float = RECENT_CHANGES_WORKER_POLL_SECONDS,
) -> None:
    with sql_audit_scope(worker_name="recent_changes", task_name="recent_changes.scan", phase="scan_loop"):
        print("Recent changes monitor initializing durable recent changes boundary")
        try:
            saved_cursor_ts, _saved_cursor_id, saved_creation_ts = await asyncio.wait_for(
                _initialize_recent_changes_state(),
                timeout=RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError as exc:
            raise RuntimeError(
                "Recent changes cursor initialization timed out; refusing to skip history"
            ) from exc
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(
                "Recent changes cursor initialization failed; refusing to skip history"
            ) from exc
        start_epoch = max(0.0, saved_cursor_ts - RECENT_CHANGES_WORKER_OVERLAP_SECONDS)
        start_rc_id = 0
        print(
            "Recent changes monitor scan loop starting "
            f"from {_format_iso8601_epoch(start_epoch)} "
            f"(saved_rc={_format_iso8601_epoch(saved_cursor_ts)}, "
            f"saved_creation={_format_iso8601_epoch(saved_creation_ts)}, "
            f"poll={poll_seconds:.1f}s)"
        )
        await _update_recent_changes_audit_state(
            task="recent_changes.scan",
            phase="scan_loop",
            status="idle",
            details={
                "saved_cursor_ts": _format_iso8601_epoch(saved_cursor_ts),
                "saved_creation_ts": _format_iso8601_epoch(saved_creation_ts),
                "start_epoch": _format_iso8601_epoch(start_epoch),
            },
        )
        while True:
            run_started = time.monotonic()
            try:
                rc_pass_started = time.monotonic()
                updated, rc_creation_updated, cursor = await _run_recent_changes_scan_pass(
                    start_epoch,
                    start_rc_id,
                )
                latest_seen, latest_rc_id, latest_creation_in_pass, scan_start_epoch = cursor
                rc_lag_seconds = None if latest_seen is None else time.time() - latest_seen
                if latest_seen is not None:
                    await _save_recent_changes_state(
                        latest_seen,
                        latest_rc_id,
                        latest_creation_in_pass if latest_creation_in_pass is not None else saved_creation_ts,
                    )
                await _record_scan_throughput(updated + rc_creation_updated)
                rc_pass_seconds = time.monotonic() - rc_pass_started
                latest_creation_seen = latest_creation_in_pass if latest_creation_in_pass is not None else saved_creation_ts
                scan_range_text = (
                    f"{_format_iso8601_epoch(scan_start_epoch)}..{_format_iso8601_epoch(latest_seen)}"
                    if latest_seen is not None
                    else f"{_format_iso8601_epoch(scan_start_epoch)}..unknown"
                )
                print(
                    "Recent changes monitor scanned "
                    f"{updated} RC revid(s); "
                    f"live_creation={rc_creation_updated} row(s); "
                    f"scan_range={scan_range_text}; "
                    f"lag={_format_lag_seconds(rc_lag_seconds)}; "
                    f"rc_pass={rc_pass_seconds:.1f}s"
                )
                if latest_seen is not None:
                    start_epoch, start_rc_id = _advance_recent_changes_scan_cursor(
                        latest_seen=latest_seen,
                        latest_rc_id=latest_rc_id,
                        current_start_epoch=start_epoch,
                    )
                    saved_creation_ts = latest_creation_seen
                    print(
                        "Recent changes monitor scan cursor advanced "
                        f"to {_format_iso8601_epoch(latest_seen)} "
                        f"(rc_id={latest_rc_id}, next_start={_format_iso8601_epoch(start_epoch)}, "
                        f"next_rc_id={start_rc_id})"
                    )
                else:
                    print(
                        "Recent changes monitor scan found no rows "
                        f"after {_format_iso8601_epoch(start_epoch)}"
                    )
                await _emit_recent_changes_observability(
                    worker_name="recent_changes_scan",
                    queue=await _scan_queue_stats(),
                    throughput=await _scan_throughput_snapshot(),
                )
                await _update_recent_changes_audit_state(
                    task="recent_changes.scan",
                    phase="scan_idle",
                    status="idle",
                    details={
                        "updated": updated,
                        "creation_updated": rc_creation_updated,
                        "scan_range": scan_range_text,
                        "lag_seconds": rc_lag_seconds,
                    },
                )
            except Exception as exc:  # noqa: BLE001
                print(f"Recent changes monitor scan loop failed: {exc}")
                await _update_recent_changes_audit_state(
                    task="recent_changes.scan",
                    phase="scan_error",
                    status="error",
                    details={"error": str(exc)},
                )
            await asyncio.sleep(max(0.0, poll_seconds - (time.monotonic() - run_started)))


async def recent_changes_worker_loop(
    *,
    poll_seconds: float = RECENT_CHANGES_WORKER_POLL_SECONDS,
) -> None:
    _sync_modules()
    from wd_notability.metadata.actors import _actor_backfill_loop, _actor_rename_loop
    from wd_notability.metadata.deletion import deletion_monitor_loop

    with acquire_file_lock(RECENT_CHANGES_WORKER_LOCK_TARGET):
        print(
            "Recent changes monitor starting coroutines: "
            "scan, deletion, actor-backfill, actor-rename, heartbeat"
        )
        tasks = [
            asyncio.create_task(
                _recent_changes_scan_loop(poll_seconds=poll_seconds),
                name="recent_changes.scan",
            ),
            asyncio.create_task(
                deletion_monitor_loop(
                    poll_seconds=CONTENT_DELETION_WORKER_POLL_SECONDS,
                    batch_size=CONTENT_DELETION_WORKER_BATCH_SIZE,
                ),
                name="recent_changes.deletion",
            ),
            asyncio.create_task(
                _actor_backfill_loop(poll_seconds=poll_seconds),
                name="recent_changes.actor_backfill",
            ),
            asyncio.create_task(
                _actor_rename_loop(poll_seconds=poll_seconds),
                name="recent_changes.actor_rename",
            ),
            asyncio.create_task(
                _recent_changes_heartbeat_loop(),
                name="recent_changes.heartbeat",
            ),
        ]
        await asyncio.gather(*tasks)


async def _deletion_queue_stats_unused() -> dict[str, int | None]:
    return await _deletion_queue_stats()


__all__ = [
    "CACHE",
    "ARCHIVE_CREATION_BACKFILL_LIMIT",
    "ARCHIVE_CREATION_LOOKUP_STATE_KEY",
    "CONTENT_DELETION_WORKER_BATCH_SIZE",
    "CONTENT_DELETION_WORKER_POLL_SECONDS",
    "RECENT_CHANGES_LOOKUP_STATE_KEY",
    "RECENT_CHANGES_OBSERVABILITY_LAST_EMITTED",
    "RECENT_CHANGES_OBSERVABILITY_LOCK",
    "RECENT_CHANGES_OBSERVABILITY_SAMPLE_SECONDS",
    "RECENT_CHANGES_REPLICA_QUERY_LIMIT",
    "RECENT_CHANGES_SCAN_THROUGHPUT_LOCK",
    "RECENT_CHANGES_SCAN_THROUGHPUT_STARTED_AT",
    "RECENT_CHANGES_SCAN_THROUGHPUT_TOTAL_PROCESSED",
    "RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS",
    "RECENT_CHANGES_WORKER_LOCK_TARGET",
    "RECENT_CHANGES_WORKER_OVERLAP_SECONDS",
    "RECENT_CHANGES_WORKER_POLL_SECONDS",
    "REVISION_CREATION_BACKFILL_LIMIT",
    "REVISION_CREATION_LOOKUP_STATE_KEY",
    "_RECENT_CHANGES_REPLICA",
    "_creation_metadata_is_empty",
    "_creation_metadata_written_details",
    "_creation_range_from_rows",
    "_deletion_queue_stats",
    "_emit_recent_changes_observability",
    "_advance_recent_changes_scan_cursor",
    "_format_iso8601_epoch",
    "_format_lag_seconds",
    "_load_creation_cursor_state",
    "_load_recent_changes_state",
    "_initialize_recent_changes_state",
    "_record_recent_changes_trace",
    "_record_scan_throughput",
    "_recent_changes_scan_loop",
    "_recent_changes_written_details",
    "_run_recent_changes_scan_pass",
    "_run_recent_changes_scan_pass_impl",
    "_save_creation_cursor_state",
    "_save_recent_changes_state",
    "_scan_queue_stats",
    "_scan_throughput_snapshot",
    "_sync_modules",
    "_throughput_snapshot",
    "_trace_creation_rows",
    "_upsert_creation_rows",
    "count_recent_changes_backlog",
    "queue_stats",
    "recent_changes_worker_loop",
]
