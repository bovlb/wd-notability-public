from __future__ import annotations

import asyncio
import time
from contextlib import closing

from wd_notability.creations import CREATIONS
from wd_notability.evaluation_cache import CACHE
from wd_notability.sql_audit import emit_sql_event, sql_audit_scope
from wd_notability.metadata.recent_changes import (
    RECENT_CHANGES_STARTUP_STATE_LOAD_TIMEOUT_SECONDS,
    RECENT_CHANGES_WORKER_POLL_SECONDS,
    _load_creation_cursor_state,
    _save_creation_cursor_state,
    _update_recent_changes_audit_state,
)


ACTOR_BACKFILL_BATCH_SIZE = 2000
ACTOR_RENAME_BATCH_SIZE = 1000
ACTOR_RENAME_LOOKUP_STATE_KEY = "actor_rename_worker_cursor"


def _normalize_text(value: object) -> str | None:
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value or None


async def _bootstrap_actor_rename_cursor() -> int:
    if not CREATIONS._config.enabled:
        return 0

    query = "SELECT COALESCE(MAX(log_id), 0) FROM logging"
    call_id = f"recent-changes-actor-rename-bootstrap-{time.monotonic_ns()}"
    started = time.perf_counter()
    emit_sql_event(
        event="start",
        operation="replica_connect",
        sql="connect_replica",
        call_id=call_id,
        database="replica",
    )
    try:
        connection = CREATIONS._connect_replica()
    except Exception as exc:  # noqa: BLE001
        emit_sql_event(
            event="error",
            operation="replica_connect",
            sql="connect_replica",
            call_id=call_id,
            duration_ms=max(0.0, (time.perf_counter() - started) * 1000.0),
            error=exc,
            database="replica",
        )
        raise

    with closing(connection) as db:
        emit_sql_event(
            event="finish",
            operation="replica_connect",
            sql="connect_replica",
            call_id=call_id,
            duration_ms=max(0.0, (time.perf_counter() - started) * 1000.0),
            database="replica",
        )
        cursor = db.cursor()
        rendered_query = CREATIONS._render_replica_sql(cursor, query, ())
        query_started = time.perf_counter()
        emit_sql_event(
            event="start",
            operation="replica_execute",
            sql=rendered_query,
            call_id=call_id,
            params_count=0,
            database="replica",
            extra={
                "worker": "recent_changes",
                "task": "recent_changes.actor_rename",
                "phase": "bootstrap_actor_rename_cursor",
            },
        )
        try:
            cursor.execute(query)
            row = cursor.fetchone()
        except Exception as exc:  # noqa: BLE001
            emit_sql_event(
                event="error",
                operation="replica_execute",
                sql=rendered_query,
                call_id=call_id,
                params_count=0,
                duration_ms=max(0.0, (time.perf_counter() - query_started) * 1000.0),
                error=exc,
                database="replica",
                extra={
                    "worker": "recent_changes",
                    "task": "recent_changes.actor_rename",
                    "phase": "bootstrap_actor_rename_cursor",
                },
            )
            raise

    emit_sql_event(
        event="finish",
        operation="replica_execute",
        sql=rendered_query,
        call_id=call_id,
        params_count=0,
        duration_ms=max(0.0, (time.perf_counter() - query_started) * 1000.0),
        result_count=1 if row is not None else 0,
        database="replica",
        extra={
            "worker": "recent_changes",
            "task": "recent_changes.actor_rename",
            "phase": "bootstrap_actor_rename_cursor",
        },
    )
    if not row or row[0] is None:
        return 0
    try:
        return max(0, int(row[0]))
    except (TypeError, ValueError):
        return 0


def _parse_php_serialized_string_map(value: object) -> dict[str, str]:
    text = _normalize_text(value)
    if text is None or "s:" not in text:
        return {}

    mapping: dict[str, str] = {}
    idx = 0
    while True:
        key_start = text.find('s:', idx)
        if key_start < 0:
            break
        key_quote_start = text.find('"', key_start)
        if key_quote_start < 0:
            break
        key_quote_end = text.find('"', key_quote_start + 1)
        if key_quote_end < 0:
            break
        key = text[key_quote_start + 1: key_quote_end]
        value_sep = text.find(';', key_quote_end + 1)
        if value_sep < 0:
            break
        value_type_start = value_sep + 1
        if text.startswith('s:', value_type_start):
            value_quote_start = text.find('"', value_type_start)
            value_quote_end = text.find('"', value_quote_start + 1)
            if value_quote_start > 0 and value_quote_end > value_quote_start:
                mapping[key] = text[value_quote_start + 1: value_quote_end]
                idx = value_quote_end + 1
                continue
        idx = value_sep + 1
    return mapping


def _rename_usernames_from_log_params(log_title: object, log_params: object) -> tuple[str | None, str | None]:
    old_name = _normalize_text(log_title)
    params_text = _normalize_text(log_params)
    if params_text is None:
        return old_name, None

    parsed = _parse_php_serialized_string_map(params_text)
    if not parsed:
        return old_name, params_text

    for key in ("oldusername", "olduser", "oldname"):
        if key in parsed:
            old_name = _normalize_text(parsed[key]) or old_name
            break

    new_name: str | None = None
    for key in ("newusername", "newuser", "newname"):
        if key in parsed:
            new_name = _normalize_text(parsed[key])
            if new_name is not None:
                break

    if new_name is None:
        for key, value in parsed.items():
            if key.lower().startswith("new"):
                new_name = _normalize_text(value)
                if new_name is not None:
                    break

    return old_name, new_name


def _fetch_actor_rename_rows(cursor_id: int, limit: int) -> list[tuple[int, object, object]]:
    if limit < 1 or not CREATIONS._config.enabled:
        return []

    query = """
        SELECT log_id, log_title, log_params
        FROM logging
        WHERE log_namespace < 0
          AND log_type = 'renameuser'
          AND log_action IN ('', 'renameuser')
          AND log_id > %s
        ORDER BY log_id ASC
        LIMIT %s
    """
    call_id = f"recent-changes-actor-rename-{time.monotonic_ns()}"
    connect_started = time.perf_counter()
    emit_sql_event(
        event="start",
        operation="replica_connect",
        sql="connect_replica",
        call_id=call_id,
        database="replica",
        extra={
            "worker": "recent_changes",
            "task": "recent_changes.actor_rename",
            "phase": "fetch_actor_rename_rows",
        },
    )
    try:
        connection = CREATIONS._connect_replica()
    except Exception as exc:  # noqa: BLE001
        emit_sql_event(
            event="error",
            operation="replica_connect",
            sql="connect_replica",
            call_id=call_id,
            duration_ms=max(0.0, (time.perf_counter() - connect_started) * 1000.0),
            error=exc,
            database="replica",
            extra={
                "worker": "recent_changes",
                "task": "recent_changes.actor_rename",
                "phase": "fetch_actor_rename_rows",
            },
        )
        raise

    rows: list[tuple[int, object, object]] = []
    with closing(connection) as db:
        emit_sql_event(
            event="finish",
            operation="replica_connect",
            sql="connect_replica",
            call_id=call_id,
            duration_ms=max(0.0, (time.perf_counter() - connect_started) * 1000.0),
            database="replica",
            extra={
                "worker": "recent_changes",
                "task": "recent_changes.actor_rename",
                "phase": "fetch_actor_rename_rows",
            },
        )
        with db.cursor() as cursor:
            rendered_query = CREATIONS._render_replica_sql(cursor, query, (cursor_id, limit))
            query_started = time.perf_counter()
            emit_sql_event(
                event="start",
                operation="replica_execute",
                sql=rendered_query,
                call_id=call_id,
                params_count=2,
                database="replica",
                extra={
                    "worker": "recent_changes",
                    "task": "recent_changes.actor_rename",
                    "phase": "fetch_actor_rename_rows",
                    "params": [cursor_id, limit],
                },
            )
            try:
                cursor.execute(query, (cursor_id, limit))
                rows = cursor.fetchall()
            except Exception as exc:  # noqa: BLE001
                emit_sql_event(
                    event="error",
                    operation="replica_execute",
                    sql=rendered_query,
                    call_id=call_id,
                    params_count=2,
                    duration_ms=max(0.0, (time.perf_counter() - query_started) * 1000.0),
                    error=exc,
                    database="replica",
                    extra={
                        "worker": "recent_changes",
                        "task": "recent_changes.actor_rename",
                        "phase": "fetch_actor_rename_rows",
                        "params": [cursor_id, limit],
                    },
                )
                raise
    emit_sql_event(
        event="finish",
        operation="replica_execute",
        sql=rendered_query,
        call_id=call_id,
        params_count=2,
        duration_ms=max(0.0, (time.perf_counter() - query_started) * 1000.0),
        result_count=len(rows),
        database="replica",
        extra={
            "worker": "recent_changes",
            "task": "recent_changes.actor_rename",
            "phase": "fetch_actor_rename_rows",
            "params": [cursor_id, limit],
        },
    )
    normalized_rows: list[tuple[int, object, object]] = []
    for log_id, log_title, log_params in rows:
        try:
            normalized_rows.append((int(log_id), log_title, log_params))
        except (TypeError, ValueError):
            continue
    return normalized_rows


async def _load_actor_rename_state() -> int:
    return await _load_creation_cursor_state(
        ACTOR_RENAME_LOOKUP_STATE_KEY,
        bootstrap_cursor=await _bootstrap_actor_rename_cursor(),
    )


async def _save_actor_rename_state(cursor_id: int | None) -> None:
    await _save_creation_cursor_state(ACTOR_RENAME_LOOKUP_STATE_KEY, cursor_id)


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
    rows = await asyncio.to_thread(_fetch_actor_rename_rows, cursor_id, ACTOR_RENAME_BATCH_SIZE)

    rename_names: list[str] = []
    last_log_id: int | None = None
    for log_id, log_title, log_params in rows:
        try:
            log_id_num = int(log_id)
        except (TypeError, ValueError):
            continue
        last_log_id = log_id_num
        _old_name, new_name = _rename_usernames_from_log_params(log_title, log_params)
        if new_name is None:
            continue
        rename_names.append(new_name)

    if rename_names:
        try:
            actor_rows = await asyncio.to_thread(
                CREATIONS.fetch_actor_metadata_from_names,
                rename_names,
            )
        except Exception as exc:  # noqa: BLE001
            print(f"Recent changes monitor actor-rename replica lookup failed: {exc}")
            raise
        if not actor_rows:
            message = (
                "Recent changes monitor actor-rename found no replica rows "
                f"for {len(rename_names)} rename event(s)"
            )
            print(message)
            raise RuntimeError(message)
        updated = await CACHE.upsert_actor_many(actor_rows)
        print(
            "Recent changes monitor actor-rename updated "
            f"{updated} actor row(s) from {len(rename_names)} rename event(s)"
        )
    else:
        print(
            "Recent changes monitor actor-rename found nothing "
            f"after log_id>{cursor_id}"
        )

    if last_log_id is None:
        return cursor_id, len(rename_names), False

    await _save_actor_rename_state(last_log_id)
    return last_log_id, len(rename_names), True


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
