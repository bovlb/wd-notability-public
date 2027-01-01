from __future__ import annotations

import asyncio
import json
import time

from wd_notability import cache_state
from wd_notability.creations import CREATIONS
from wd_notability.evaluation_cache import CACHE
from wd_notability.sql_audit import sql_audit_scope
from wd_notability.metadata.recent_changes import (
    RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS,
    RECENT_CHANGES_WORKER_POLL_SECONDS,
    _update_recent_changes_audit_state,
)


ACTOR_BACKFILL_BATCH_SIZE = 2000
ACTOR_RENAME_BATCH_SIZE = 1000
# Replay User-namespace events once, independent of the old negative-namespace cursor.
ACTOR_RENAME_LOOKUP_STATE_KEY = "actor_rename_user_log_id"


async def _load_actor_rename_state() -> int:
    payload = await cache_state.get_lookup_state(CACHE, ACTOR_RENAME_LOOKUP_STATE_KEY)
    if payload:
        try:
            return max(0, int(json.loads(payload)["log_id"]))
        except (KeyError, TypeError, ValueError):
            print("Invalid actor rename cursor, replaying rename history")
    return 0


async def _save_actor_rename_state(cursor_id: int) -> None:
    await cache_state.set_lookup_state(
        CACHE, ACTOR_RENAME_LOOKUP_STATE_KEY, json.dumps({"log_id": cursor_id})
    )


async def _run_actor_backfill_pass(after_actor_id: int, limit: int = ACTOR_BACKFILL_BATCH_SIZE) -> tuple[int, int]:
    missing_actor_ids, next_after_actor_id = await CACHE.scan_missing_actor_ids(
        after_actor_id=after_actor_id, limit=limit
    )
    if not missing_actor_ids:
        return 0, next_after_actor_id

    actor_rows = await asyncio.to_thread(CREATIONS.fetch_actor_metadata_from_ids, missing_actor_ids)
    if not actor_rows:
        print(
            "Recent changes monitor actor backfill found no replica rows "
            f"for {len(missing_actor_ids)} actor_id(s)"
        )
        return 0, next_after_actor_id

    updated = await CACHE.upsert_actor_many(actor_rows)
    print(
        "Recent changes monitor actor backfill updated "
        f"{updated} actor row(s) from {len(missing_actor_ids)} missing actor_id(s)"
    )
    return updated, next_after_actor_id


async def _actor_backfill_loop(*, poll_seconds: float = RECENT_CHANGES_WORKER_POLL_SECONDS) -> None:
    with sql_audit_scope(worker_name="recent_changes", task_name="recent_changes.actor_backfill", phase="backfill_loop"):
        print("Recent changes monitor actor-backfill loop starting")
        after_actor_id = 0
        while True:
            run_started = time.monotonic()
            try:
                updated, after_actor_id = await _run_actor_backfill_pass(after_actor_id)
                await _update_recent_changes_audit_state(
                    task="recent_changes.actor_backfill",
                    phase="backfill_idle",
                    status="idle",
                    details={"updated": updated, "after_actor_id": after_actor_id},
                )
            except Exception as exc:  # noqa: BLE001
                print(f"Recent changes monitor actor-backfill loop failed: {exc}")
                await _update_recent_changes_audit_state(
                    task="recent_changes.actor_backfill",
                    phase="backfill_error",
                    status="error",
                    details={"error": str(exc)},
                )
            await asyncio.sleep(max(0.0, poll_seconds - (time.monotonic() - run_started)))


async def _run_actor_rename_pass(cursor_id: int) -> tuple[int, int, bool]:
    rows = await asyncio.to_thread(CREATIONS.fetch_actor_rename_rows, cursor_id, ACTOR_RENAME_BATCH_SIZE)
    if not rows:
        return cursor_id, 0, False

    # User page titles contain the old name. Resolve cached IDs against the
    # current replica so successive renames never restore an intermediate name.
    old_names = [title.replace("_", " ") for _, title in rows]
    cached = await CACHE.lookup_actor_ids(old_names)
    if cached:
        actor_ids = list(dict.fromkeys(cached.values()))
        actors = await asyncio.to_thread(CREATIONS.fetch_actor_metadata_from_ids, actor_ids)
        missing = set(actor_ids).difference(actor.actor_id for actor in actors)
        if missing:
            raise RuntimeError(f"Actor rename lookup missing {len(missing)} replica rows")
        await CACHE.upsert_actor_many(actors)

    last_log_id = rows[-1][0]
    await _save_actor_rename_state(last_log_id)
    return last_log_id, len(rows), True


async def _actor_rename_loop(*, poll_seconds: float = RECENT_CHANGES_WORKER_POLL_SECONDS) -> None:
    with sql_audit_scope(worker_name="recent_changes", task_name="recent_changes.actor_rename", phase="rename_loop"):
        print("Recent changes monitor actor-rename loop loading cursor state")
        try:
            cursor_id = await asyncio.wait_for(
                _load_actor_rename_state(),
                timeout=RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError:
            print("Recent changes monitor actor-rename state load timed out; starting from bootstrap cursor")
            cursor_id = 0
        except Exception as exc:  # noqa: BLE001
            print(f"Recent changes monitor actor-rename state load failed: {exc}")
            cursor_id = 0
        print(
            "Recent changes monitor actor-rename loop starting "
            f"after log_id>{cursor_id} (poll={poll_seconds:.1f}s)"
        )
        while True:
            run_started = time.monotonic()
            try:
                cursor_id, batch_size, advanced = await _run_actor_rename_pass(cursor_id)
                if advanced:
                    await _update_recent_changes_audit_state(
                        task="recent_changes.actor_rename",
                        phase="rename_idle",
                        status="idle",
                        details={"cursor_id": cursor_id, "batch_size": batch_size},
                    )
            except Exception as exc:  # noqa: BLE001
                print(f"Recent changes monitor actor-rename loop failed: {exc}")
                await _update_recent_changes_audit_state(
                    task="recent_changes.actor_rename",
                    phase="rename_error",
                    status="error",
                    details={"error": str(exc)},
                )
            await asyncio.sleep(max(0.0, poll_seconds - (time.monotonic() - run_started)))
