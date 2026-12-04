from __future__ import annotations

import json
import logging
import os
import traceback
from pathlib import Path
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Mapping
from uuid import uuid4


def _env_flag(name: str, *, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    text = value.strip().lower()
    if text in {"1", "true", "yes", "on"}:
        return True
    if text in {"0", "false", "no", "off"}:
        return False
    return default


SQL_AUDIT_ENABLED = _env_flag("WD_NOTABILITY_SQL_AUDIT_ENABLED", default=False)
SQL_AUDIT_INCLUDE_TRACEBACK_ON_SLOW = _env_flag(
    "WD_NOTABILITY_SQL_AUDIT_INCLUDE_TRACEBACK_ON_SLOW",
    default=False,
)
SQL_AUDIT_SLOW_SECONDS = float(os.getenv("WD_NOTABILITY_SQL_AUDIT_SLOW_SECONDS", "1.0"))
SQL_AUDIT_HEARTBEAT_SECONDS = float(os.getenv("WD_NOTABILITY_SQL_AUDIT_HEARTBEAT_SECONDS", "10.0"))

logger = logging.getLogger("wd_notability.sql_audit")
_AUDIT_LOG_PATH = os.getenv("WD_NOTABILITY_SQL_AUDIT_LOG_PATH")

if SQL_AUDIT_ENABLED and not logger.handlers:
    handler: logging.Handler
    if _AUDIT_LOG_PATH:
        handler = logging.FileHandler(Path(_AUDIT_LOG_PATH), encoding="utf-8")
    else:
        handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False

_AUDIT_WORKER_NAME: ContextVar[str | None] = ContextVar("sql_audit_worker_name", default=None)
_AUDIT_TASK_NAME: ContextVar[str | None] = ContextVar("sql_audit_task_name", default=None)
_AUDIT_BATCH_ID: ContextVar[str | None] = ContextVar("sql_audit_batch_id", default=None)
_AUDIT_PHASE: ContextVar[str | None] = ContextVar("sql_audit_phase", default=None)
_AUDIT_DATABASE: ContextVar[str | None] = ContextVar("sql_audit_database", default=None)


@dataclass(slots=True, frozen=True)
class SqlAuditContext:
    worker_name: str | None = None
    task_name: str | None = None
    batch_id: str | None = None
    phase: str | None = None
    database: str | None = None


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _json_default(value: object) -> object:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    raise TypeError(f"Object of type {value.__class__.__name__} is not JSON serializable")


def current_context() -> SqlAuditContext:
    return SqlAuditContext(
        worker_name=_AUDIT_WORKER_NAME.get(),
        task_name=_AUDIT_TASK_NAME.get(),
        batch_id=_AUDIT_BATCH_ID.get(),
        phase=_AUDIT_PHASE.get(),
        database=_AUDIT_DATABASE.get(),
    )


@contextmanager
def sql_audit_scope(
    *,
    worker_name: str | None = None,
    task_name: str | None = None,
    batch_id: str | None = None,
    phase: str | None = None,
    database: str | None = None,
):
    worker_token = _AUDIT_WORKER_NAME.set(worker_name)
    task_token = _AUDIT_TASK_NAME.set(task_name)
    batch_token = _AUDIT_BATCH_ID.set(batch_id)
    phase_token = _AUDIT_PHASE.set(phase)
    database_token = _AUDIT_DATABASE.set(database)
    try:
        yield
    finally:
        _AUDIT_WORKER_NAME.reset(worker_token)
        _AUDIT_TASK_NAME.reset(task_token)
        _AUDIT_BATCH_ID.reset(batch_token)
        _AUDIT_PHASE.reset(phase_token)
        _AUDIT_DATABASE.reset(database_token)


def _normalize_sql(sql: object | None) -> str | None:
    if sql is None:
        return None
    text = str(sql).strip()
    return text or None


def _coerce_int(value: object | None) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def emit_audit_record(record: Mapping[str, Any]) -> None:
    if not SQL_AUDIT_ENABLED:
        return
    logger.info(
        json.dumps(
            dict(record),
            ensure_ascii=False,
            separators=(",", ":"),
            sort_keys=True,
            default=_json_default,
        )
    )


def emit_sql_event(
    *,
    event: str,
    operation: str,
    sql: object | None = None,
    status: str | None = None,
    call_id: str | None = None,
    duration_ms: float | None = None,
    result_count: object | None = None,
    params_count: int | None = None,
    error: BaseException | None = None,
    traceback_text: str | None = None,
    include_traceback: bool = False,
    database: str | None = None,
    extra: Mapping[str, Any] | None = None,
) -> None:
    if not SQL_AUDIT_ENABLED:
        return

    context = current_context()
    payload: dict[str, Any] = {
        "ts": _utc_now(),
        "event": event,
        "operation": operation,
        "status": status,
        "sql_call_id": call_id or str(uuid4()),
        "worker": context.worker_name,
        "task": context.task_name,
        "batch_id": context.batch_id,
        "phase": context.phase,
        "sql": _normalize_sql(sql),
        "duration_ms": None if duration_ms is None else round(float(duration_ms), 3),
        "result_count": _coerce_int(result_count),
        "params_count": params_count,
        "database": database or context.database or "private",
    }
    if extra:
        payload.update(extra)
    if error is not None:
        payload["error_type"] = error.__class__.__name__
        payload["error_message"] = str(error)
        payload["traceback"] = traceback_text or traceback.format_exc()
    elif include_traceback or (duration_ms is not None and duration_ms >= SQL_AUDIT_SLOW_SECONDS and SQL_AUDIT_INCLUDE_TRACEBACK_ON_SLOW):
        payload["traceback"] = traceback_text or "".join(traceback.format_stack(limit=8))

    emit_audit_record(payload)
