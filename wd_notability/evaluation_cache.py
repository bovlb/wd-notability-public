from __future__ import annotations

import asyncio
import calendar
import logging
import os
from contextlib import asynccontextmanager
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from typing import Any
import time
from pathlib import Path
from datetime import UTC, datetime

import pymysql

from wd_notability.creations import CREATIONS, CreationMetadata, _normalize_text
from wd_notability.db_env import credentials_from_env, require_env_value
import wd_notability.actor_cache as actor_cache
import wd_notability.content.db_read as content_db_read
import wd_notability.content.db_write as content_db_write
from wd_notability.observability import ObservabilityStore
import wd_notability.creation_cache as creation_cache
import wd_notability.inlinks.cache as inlinks_cache
import wd_notability.inlinks.db_read as inlinks_db_read
import wd_notability.inlinks.report_db_read as inlinks_report_db_read
import wd_notability.cache_state as cache_state
from wd_notability.item_trace import TraceManager
from wd_notability.sql_audit import emit_sql_event
from wd_notability.models import (
    NotabilityLevel,
    QID,
    EvaluationResult,
    NotabilityCriterion,
)
from wd_notability.interest import InterestStore
from wd_notability.redis_events import RedisEventBus

# Upper bound used when clamping unsigned cache fields.
UINT32_MAX = 2**32 - 1
# Default timeout for cache processing tasks when the environment does not override it.
DEFAULT_PROCESSING_TIMEOUT_SECONDS = 300
# Warn when a cache write exceeds this many seconds.
DEFAULT_SLOW_WRITE_WARNING_SECONDS = float(os.environ.get(
    "WD_NOTABILITY_SLOW_WRITE_WARNING_SECONDS", "1.0"))
# Default batch size for multi-row writes into the cache.
DEFAULT_WRITE_CHUNK_SIZE = 500
CONTENT_POLICY_UPDATED_AT_LOOKUP_STATE_KEY = cache_state.CONTENT_POLICY_UPDATED_AT_LOOKUP_STATE_KEY

logger = logging.getLogger(__name__)


async def _run_in_thread_with_timeout(
    timeout_seconds: float,
    function,
    *args,
    **kwargs,
):
    """Run blocking MariaDB work without allowing its awaiter to hang forever."""
    return await asyncio.wait_for(
        asyncio.to_thread(function, *args, **kwargs),
        timeout=timeout_seconds,
    )


class _MariaDBCursorAdapter:
    def __init__(
        self,
        cursor,
        *,
        sql: str,
        started_at: float,
        call_id: str,
        select_like: bool,
        params_count: int | None,
        processing_timeout_seconds: float,
    ):
        self._cursor = cursor
        self._sql = sql
        self._started_at = started_at
        self._call_id = call_id
        self._select_like = select_like
        self._params_count = params_count
        self._processing_timeout_seconds = processing_timeout_seconds
        self._finished = False
        self._finish_operation = "fetch" if select_like else "execute"
        self._fetched_count = 0

    @property
    def rowcount(self) -> int:
        return int(self._cursor.rowcount)

    def _finish(self, *, operation: str, status: str, result_count: int | None = None, error: BaseException | None = None) -> None:
        if self._finished and status == "ok":
            return
        duration_ms = max(0.0, (time.perf_counter() - self._started_at) * 1000.0)
        emit_sql_event(
            event="finish" if status == "ok" else "error",
            operation=operation,
            sql=self._sql,
            status=status,
            call_id=self._call_id,
            duration_ms=duration_ms,
            result_count=result_count,
            params_count=self._params_count,
            error=error,
        )
        if status == "ok":
            self._finished = True

    async def fetchall(self):
        started = time.perf_counter()
        try:
            rows = await _run_in_thread_with_timeout(
                self._processing_timeout_seconds,
                self._cursor.fetchall,
            )
        except Exception as exc:  # noqa: BLE001
            duration_ms = max(0.0, (time.perf_counter() - self._started_at) * 1000.0)
            emit_sql_event(
                event="error",
                operation="fetchall",
                sql=self._sql,
                status="error",
                call_id=self._call_id,
                duration_ms=duration_ms,
                params_count=self._params_count,
                error=exc,
            )
            raise
        result_count = len(rows) if rows is not None else 0
        duration_ms = max(0.0, (time.perf_counter() - self._started_at) * 1000.0)
        emit_sql_event(
            event="finish",
            operation="fetchall",
            sql=self._sql,
            status="ok",
            call_id=self._call_id,
            duration_ms=duration_ms,
            result_count=result_count,
            params_count=self._params_count,
            extra={"fetch_ms": round(max(0.0, (time.perf_counter() - started) * 1000.0), 3)},
        )
        self._finished = True
        return rows

    async def fetchmany(self, size: int | None = None):
        fetch_size = 1 if size is None else max(1, int(size))
        started = time.perf_counter()
        try:
            rows = await _run_in_thread_with_timeout(
                self._processing_timeout_seconds,
                self._cursor.fetchmany,
                fetch_size,
            )
        except Exception as exc:  # noqa: BLE001
            duration_ms = max(0.0, (time.perf_counter() - self._started_at) * 1000.0)
            emit_sql_event(
                event="error",
                operation="fetchmany",
                sql=self._sql,
                status="error",
                call_id=self._call_id,
                duration_ms=duration_ms,
                params_count=self._params_count,
                error=exc,
            )
            raise
        self._fetched_count += len(rows) if rows is not None else 0
        duration_ms = max(0.0, (time.perf_counter() - self._started_at) * 1000.0)
        emit_sql_event(
            event="finish",
            operation="fetchmany",
            sql=self._sql,
            status="ok",
            call_id=self._call_id,
            duration_ms=duration_ms,
            result_count=len(rows) if rows is not None else 0,
            params_count=self._params_count,
            extra={
                "fetch_ms": round(max(0.0, (time.perf_counter() - started) * 1000.0), 3),
                "fetched_count": self._fetched_count,
            },
        )
        if not rows or len(rows) < fetch_size:
            self._finished = True
        return rows

    async def fetchone(self):
        started = time.perf_counter()
        try:
            row = await _run_in_thread_with_timeout(
                self._processing_timeout_seconds,
                self._cursor.fetchone,
            )
        except Exception as exc:  # noqa: BLE001
            duration_ms = max(0.0, (time.perf_counter() - self._started_at) * 1000.0)
            emit_sql_event(
                event="error",
                operation="fetchone",
                sql=self._sql,
                status="error",
                call_id=self._call_id,
                duration_ms=duration_ms,
                params_count=self._params_count,
                error=exc,
            )
            raise
        duration_ms = max(0.0, (time.perf_counter() - self._started_at) * 1000.0)
        emit_sql_event(
            event="finish",
            operation="fetchone",
            sql=self._sql,
            status="ok",
            call_id=self._call_id,
            duration_ms=duration_ms,
            result_count=0 if row is None else 1,
            params_count=self._params_count,
            extra={"fetch_ms": round(max(0.0, (time.perf_counter() - started) * 1000.0), 3)},
        )
        self._finished = True
        return row

    async def close(self) -> None:
        await _run_in_thread_with_timeout(
            self._processing_timeout_seconds,
            self._cursor.close,
        )


class _MariaDBConnectionAdapter:
    def __init__(self, connection, *, processing_timeout_seconds: float):
        self._connection = connection
        self._processing_timeout_seconds = processing_timeout_seconds

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()

    @staticmethod
    def _translate_sql(sql: str) -> str:
        sql = sql.replace("?", "%s")
        if sql.strip().upper() == "BEGIN IMMEDIATE":
            return "START TRANSACTION"
        if "INSERT OR IGNORE" in sql.upper():
            sql = sql.replace("INSERT OR IGNORE", "INSERT IGNORE")
        return sql

    @staticmethod
    def _select_like(sql: str) -> bool:
        normalized = sql.lstrip().upper()
        return normalized.startswith(("SELECT", "SHOW", "WITH", "EXPLAIN", "DESCRIBE", "DESC"))

    async def execute(self, sql: str, params: Sequence[Any] | None = None):
        translated = self._translate_sql(sql)
        call_id = f"sql-{id(self)}-{time.monotonic_ns()}"
        params_count = None if params is None else len(params)
        select_like = self._select_like(translated)
        emit_sql_event(
            event="start",
            operation="execute",
            sql=translated,
            status="running",
            call_id=call_id,
            params_count=params_count,
        )

        def _run():
            if select_like:
                cursor = self._connection.cursor(pymysql.cursors.SSCursor)
            else:
                cursor = self._connection.cursor()
            cursor.execute(translated, params or ())
            return cursor

        started = time.perf_counter()
        try:
            cursor = await _run_in_thread_with_timeout(
                self._processing_timeout_seconds,
                _run,
            )
        except Exception as exc:  # noqa: BLE001
            emit_sql_event(
                event="error",
                operation="execute",
                sql=translated,
                status="error",
                call_id=call_id,
                duration_ms=max(0.0, (time.perf_counter() - started) * 1000.0),
                params_count=params_count,
                error=exc,
            )
            raise

        adapter = _MariaDBCursorAdapter(
            cursor,
            sql=translated,
            started_at=started,
            call_id=call_id,
            select_like=select_like,
            params_count=params_count,
            processing_timeout_seconds=self._processing_timeout_seconds,
        )
        if not select_like:
            adapter._finish(
                operation="execute",
                status="ok",
                result_count=max(0, adapter.rowcount),
            )
        return adapter

    async def executemany(self, sql: str, seq_of_params: Sequence[Sequence[Any]]):
        translated = self._translate_sql(sql)
        call_id = f"sql-{id(self)}-{time.monotonic_ns()}"
        params_count = len(seq_of_params)
        emit_sql_event(
            event="start",
            operation="executemany",
            sql=translated,
            status="running",
            call_id=call_id,
            params_count=params_count,
        )

        def _run():
            cursor = self._connection.cursor()
            cursor.executemany(translated, seq_of_params)
            return cursor

        started = time.perf_counter()
        try:
            cursor = await _run_in_thread_with_timeout(
                self._processing_timeout_seconds,
                _run,
            )
        except Exception as exc:  # noqa: BLE001
            emit_sql_event(
                event="error",
                operation="executemany",
                sql=translated,
                status="error",
                call_id=call_id,
                duration_ms=max(0.0, (time.perf_counter() - started) * 1000.0),
                params_count=params_count,
                error=exc,
            )
            raise
        emit_sql_event(
            event="finish",
            operation="executemany",
            sql=translated,
            status="ok",
            call_id=call_id,
            duration_ms=max(0.0, (time.perf_counter() - started) * 1000.0),
            result_count=max(0, int(cursor.rowcount)),
            params_count=params_count,
        )
        return _MariaDBCursorAdapter(
            cursor,
            sql=translated,
            started_at=started,
            call_id=call_id,
            select_like=False,
            params_count=params_count,
            processing_timeout_seconds=self._processing_timeout_seconds,
        )

    async def commit(self) -> None:
        await _run_in_thread_with_timeout(
            self._processing_timeout_seconds,
            self._connection.commit,
        )

    async def close(self) -> None:
        await _run_in_thread_with_timeout(
            self._processing_timeout_seconds,
            self._connection.close,
        )


def _to_epoch_seconds(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, datetime):
        dt = value.astimezone(
            UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return int(calendar.timegm(dt.utctimetuple()))
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.isdigit():
        try:
            return int(text)
        except ValueError:
            return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int(calendar.timegm(dt.utctimetuple()))


def _to_optional_int(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, datetime):
        dt = value.astimezone(
            UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return int(calendar.timegm(dt.utctimetuple()))
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _to_utc_datetime(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, int):
        return datetime.fromtimestamp(value, tz=UTC)
    if isinstance(value, float):
        return datetime.fromtimestamp(value, tz=UTC)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.isdigit():
        try:
            return datetime.fromtimestamp(int(text), tz=UTC)
        except (OverflowError, ValueError):
            return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _to_utc_datetime_string(value: object) -> str | None:
    dt = _to_utc_datetime(value)
    if dt is None:
        return None
    return dt.isoformat(timespec="microseconds").replace("+00:00", "Z")


class EvaluationCache:
    """Cache for evaluation summaries, backed by MariaDB."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        processing_timeout_seconds: int | None = None,
        *,
        events: RedisEventBus | None = None,
    ):
        self._backend_name = "mariadb"
        self.db_path = ""
        self.database = require_env_value("TOOLSDB_DATABASE")
        self.host = require_env_value("TOOLSDB_HOST")
        timeout_from_env = int(os.environ.get(
            "WD_NOTABILITY_TASK_PROCESSING_TIMEOUT_SECONDS", DEFAULT_PROCESSING_TIMEOUT_SECONDS))
        timeout = timeout_from_env if processing_timeout_seconds is None else processing_timeout_seconds
        self.processing_timeout_seconds = max(1, int(timeout))
        self.query_timeout_seconds = max(
            1.0,
            float(os.environ.get("WD_NOTABILITY_MAIN_CACHE_QUERY_TIMEOUT_SECONDS", "30.0")),
        )
        self._initialized = False
        self._initialize_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self.observability = ObservabilityStore(self)
        self.item_trace = TraceManager(self)
        self.interest = InterestStore(self)
        self.pubsub = self.interest
        self.events = events

    async def initialize(self) -> None:
        if self._initialized:
            return

        async with self._initialize_lock:
            if self._initialized:
                return
            from wd_notability.schema_migrations import validate_main_cache_schema

            await validate_main_cache_schema(self)
            self._initialized = True

    async def _open_connection(self):
        """Open a connection with a busy timeout so reads never hang on writer locks."""
        credentials = credentials_from_env(
            "TOOLSDB_USER",
            "TOOLSDB_PASSWORD",
        )
        connection = await _run_in_thread_with_timeout(
            self.processing_timeout_seconds,
            pymysql.connect,
            user=credentials.user,
            password=credentials.password,
            host=self.host,
            port=int(require_env_value("TOOLSDB_PORT")),
            database=self.database,
            charset="utf8mb4",
            connect_timeout=min(10.0, self.query_timeout_seconds),
            read_timeout=self.query_timeout_seconds,
            write_timeout=self.query_timeout_seconds,
            # Keep read-only dispatcher/API lookups from holding an implicit
            # transaction open across polls.
            autocommit=True,
        )
        return _MariaDBConnectionAdapter(
            connection,
            processing_timeout_seconds=self.processing_timeout_seconds,
        )

    async def close(self) -> None:
        await self.item_trace.close()
        if self.events is not None:
            await self.events.close()
        return None

    async def publish_cache_changes(
        self,
        kind: str,
        qids: Sequence[str | int],
    ) -> None:
        if self.events is None or not qids:
            return
        try:
            await self.events.publish(kind, qids)
        except Exception:
            logger.warning(
                "Redis cache-change publish failed: kind=%s qids=%s",
                kind,
                len(qids),
                exc_info=True,
            )

    async def checkpoint_wal(self, *, truncate: bool = True) -> tuple[int, int, int] | None:
        return None

    @asynccontextmanager
    async def _connect(self):
        connection = await self._open_connection()
        try:
            yield connection
        finally:
            close = getattr(connection, "close", None)
            if close is not None:
                result = close()
                if asyncio.iscoroutine(result):
                    await result

    def _warn_slow_write(self, operation: str, started: float, *, row_count: int | None = None) -> None:
        elapsed = time.perf_counter() - started
        if elapsed < DEFAULT_SLOW_WRITE_WARNING_SECONDS:
            return

        extra = f", rows={row_count}" if row_count is not None else ""
        logger.warning("Slow cache write: %s took %.3fs%s",
                       operation, elapsed, extra)

    def _write_guard(self):
        return self._write_lock

    @staticmethod
    def _chunked(values: Sequence[object], size: int = DEFAULT_WRITE_CHUNK_SIZE) -> list[list[object]]:
        if size < 1:
            raise ValueError("size must be at least 1")
        return [list(values[index: index + size]) for index in range(0, len(values), size)]

    @staticmethod
    def _normalize_owner_id(owner_id: str) -> str:
        owner = owner_id.strip().lower()
        if owner not in {"gadget", "report", "inlinks", "web"}:
            raise ValueError(
                "owner_id must be gadget, report, inlinks, or web")
        return owner

    @staticmethod
    def _content_policy_join_clause() -> str:
        return """
            LEFT JOIN lookup_state policy
              ON policy.`key` = 'content_policy_updated_at'
        """

    @staticmethod
    def _redirect_target_join_clause() -> str:
        return """
            LEFT JOIN content_evaluation target_ce
              ON target_ce.qid = ce.redirect_target
        """

    @staticmethod
    def _content_policy_stale_expr() -> str:
        return """
            (
                policy.value IS NOT NULL
                AND (
                    ce.last_updated IS NULL
                    OR ce.last_updated < STR_TO_DATE(policy.value, '%%Y-%%m-%%dT%%H:%%i:%%s.%%fZ')
                )
            )
        """

    @staticmethod
    def _redirect_target_stale_expr() -> str:
        return """
            (
                ce.redirect_target IS NOT NULL
                AND (
                    ce.last_updated IS NULL
                    OR (
                        target_ce.last_updated IS NOT NULL
                        AND ce.last_updated < target_ce.last_updated
                    )
                )
            )
        """

    async def clear(self) -> None:
        await self.initialize()

        await self.clear_interest()

        async with self._write_guard():
            async with self._connect() as db:
                await db.execute("DELETE FROM content_evaluation")
                await db.execute("DELETE FROM creation_metadata")
                await db.execute("DELETE FROM actors")
                await db.execute("DELETE FROM recent_modification")
                await db.execute("DELETE FROM content_deletion_events")
                await db.execute("DELETE FROM inlinks_cache")
                await db.execute("DELETE FROM item_trace_events")
                await db.execute("DELETE FROM worker_observability_log")
                await db.commit()

    async def clear_interest(self) -> int:
        await self.initialize()

        started = time.perf_counter()
        deleted = 0
        async with self._write_guard():
            async with self._connect() as db:
                while True:
                    cursor = await db.execute("DELETE FROM interest LIMIT 5000")
                    batch_deleted = max(0, int(cursor.rowcount))
                    deleted += batch_deleted
                    if batch_deleted == 0:
                        break
                    await db.commit()
        self._warn_slow_write("clear_interest", started, row_count=deleted)
        return deleted

    @staticmethod
    def _source_lookup_state_keys(source: str) -> tuple[str, ...]:
        if source == "content":
            return (cache_state.CONTENT_BACKFILL_KEY,)
        if source == "inlinks":
            return (cache_state.INLINKS_BACKFILL_KEY,)
        return ()

    async def reset_sources(self, sources: Sequence[str]) -> int:
        await self.initialize()

        normalized_sources = [str(source).strip().lower()
                              for source in sources if str(source).strip()]
        if not normalized_sources:
            return 0

        clear_bits = 0
        lookup_state_keys: set[str] = set()
        clear_content_evaluation = False
        clear_inlinks_cache = False
        for source in normalized_sources:
            lookup_state_keys.update(self._source_lookup_state_keys(source))
            if source == "content":
                clear_content_evaluation = True
            if source == "inlinks":
                clear_inlinks_cache = True

        started = time.perf_counter()
        updated = 0

        if "interest" in normalized_sources:
            updated += await self.clear_interest()

        if clear_content_evaluation or lookup_state_keys or clear_inlinks_cache:
            async with self._write_guard():
                async with self._connect() as db:
                    if clear_content_evaluation:
                        cursor = await db.execute("DELETE FROM content_evaluation")
                        updated += max(0, int(cursor.rowcount))
                        cursor = await db.execute("DELETE FROM recent_modification")
                        updated += max(0, int(cursor.rowcount))

                    if lookup_state_keys:
                        placeholders = ", ".join(
                            "?" for _ in lookup_state_keys)
                        await db.execute(
                            f"DELETE FROM lookup_state WHERE `key` IN ({placeholders})",
                            tuple(sorted(lookup_state_keys)),
                        )
                    if clear_inlinks_cache:
                        cursor = await db.execute("DELETE FROM inlinks_cache")
                        updated += max(0, int(cursor.rowcount))

                    await db.commit()

        self._warn_slow_write("reset_sources", started, row_count=updated)
        return updated

    async def upsert_content_many(
        self,
        items: list[object],
    ) -> list[tuple[str, int]]:
        changed = await content_db_write.upsert_content_many(self, items)
        await self.publish_cache_changes(
            "content", [qid for qid, _rowcount in changed]
        )
        return changed

    async def upsert_creation_metadata_many(self, items: Sequence[object]) -> int:
        return await creation_cache.upsert_creation_metadata_many(self, items)

    async def upsert_actor_many(self, items: Sequence[object]) -> int:
        return await actor_cache.upsert_actor_many(self, items)

    async def lookup_actor_names(self, actor_ids: Sequence[object]) -> dict[int, str]:
        return await actor_cache.lookup_actor_names(self, actor_ids)

    async def lookup_actor_ids(self, actor_names: Sequence[object]) -> dict[str, int]:
        return await actor_cache.lookup_actor_ids(self, actor_names)

    async def scan_missing_actor_ids(self, *, after_actor_id: int, limit: int) -> tuple[list[int], int]:
        return await actor_cache.scan_missing_actor_ids(self, after_actor_id=after_actor_id, limit=limit)

    async def count_missing_actor_ids(self) -> int:
        return await actor_cache.count_missing_actor_ids(self)

    async def upsert_inlinks_many(self, items: Sequence[object], *, only_unknown: bool = False) -> list[tuple[str, int]]:
        await self.initialize()

        if not items:
            return []

        normalized: list[tuple[int, int, int | None, datetime]] = []
        seen: set[int] = set()
        for item in items:
            qid = getattr(item, "qid")
            qid_num = self._parse_qid(qid)
            if qid_num in seen:
                continue
            seen.add(qid_num)
            level = getattr(item, "n3_inlinks")
            inlinks_count_value = getattr(item, "inlinks_count", None)
            inlinks_count = None if inlinks_count_value is None else max(0, int(inlinks_count_value))
            inlinks_last_evaluated_value = getattr(
                item, "inlinks_last_evaluated", None)
            if inlinks_last_evaluated_value is None:
                inlinks_last_evaluated_value = datetime.now(UTC)
            normalized.append(
                (
                    qid_num,
                    int(level),
                    inlinks_count,
                    _to_utc_datetime(inlinks_last_evaluated_value),
                )
            )

        if not normalized:
            return []

        # Live work may have resolved a target while the backfill read replicas.
        # MariaDB evaluates assignments left to right, so update the level last.
        unknown = f"(n3_inlinks IS NULL OR n3_inlinks = {int(NotabilityLevel.UNKNOWN)})"
        columns = ("inlinks_count", "inlinks_last_evaluated", "n3_inlinks")
        assignments = ", ".join(
            f"{col} = IF({unknown}, VALUES({col}), {col})" if only_unknown
            else f"{col} = VALUES({col})"
            for col in columns
        )
        sqlite_filter = f"WHERE {unknown}" if only_unknown else ""

        started = time.perf_counter()
        changed_rows: list[tuple[str, int]] = []
        async with self._write_guard():
            async with self._connect() as db:
                for chunk in self._chunked(normalized):
                    values_sql = ", ".join(
                        "(%s, %s, %s, %s)" for _ in chunk
                    ) if self._backend_name == "mariadb" else ", ".join(
                        "(?, ?, ?, ?)" for _ in chunk
                    )
                    params: list[object] = []
                    for qid_num, n3_inlinks, inlinks_count, inlinks_last_evaluated in chunk:
                        params.extend(
                            [qid_num, inlinks_count, n3_inlinks, inlinks_last_evaluated])
                    if self._backend_name == "mariadb":
                        cursor = await db.execute(
                            f"""
                            INSERT INTO inlinks_cache (
                                qid, inlinks_count, n3_inlinks, inlinks_last_evaluated
                            )
                            VALUES {values_sql}
                            ON DUPLICATE KEY UPDATE {assignments}
                            RETURNING qid, n3_inlinks
                            """,
                            params,
                        )
                        rows = await cursor.fetchall()
                        changed_rows.extend(
                            (f"Q{int(row[0])}", int(row[1])) for row in rows)
                    else:
                        cursor = await db.execute(
                            f"""
                            INSERT INTO inlinks_cache (
                                qid, inlinks_count, n3_inlinks, inlinks_last_evaluated
                            )
                            VALUES {values_sql}
                            ON CONFLICT(qid) DO UPDATE SET
                                inlinks_count = excluded.inlinks_count,
                                n3_inlinks = excluded.n3_inlinks,
                                inlinks_last_evaluated = excluded.inlinks_last_evaluated
                            {sqlite_filter}
                            RETURNING qid, n3_inlinks
                            """,
                            params,
                        )
                        rows = await cursor.fetchall()
                        changed_rows.extend(
                            (f"Q{int(row[0])}", int(row[1])) for row in rows)
                    await db.commit()

        self._warn_slow_write("upsert_inlinks_many",
                              started, row_count=len(normalized))
        await self.publish_cache_changes(
            "inlinks", [qid for qid, _level in changed_rows]
        )
        return changed_rows

    @staticmethod
    def _content_counts_from_item(item: object) -> tuple[int, int, int, int, int, int]:
        has_sitelinks_value = getattr(item, "has_sitelinks_count", None)
        if has_sitelinks_value is None:
            has_sitelinks_value = 1 if bool(
                getattr(item, "has_sitelinks", False)) else 0
        has_claims_value = getattr(item, "has_claims_count", None)
        if has_claims_value is None:
            has_claims_value = 1 if bool(
                getattr(item, "has_claims", False)) else 0
        deleted_value = 1 if bool(getattr(item, "is_deleted", False)) else 0
        return (
            max(0, int(has_sitelinks_value)),
            max(0, int(has_claims_value)),
            deleted_value,
            int(getattr(item, "n1")),
            int(getattr(item, "n2a")),
            int(getattr(item, "n2b")),
        )

    @staticmethod
    def _optional_uint32(value: object, field_name: str) -> int | None:
        if value is None:
            return None
        return EvaluationCache._as_uint32(value, field_name)

    def _summary_update_timestamp_sql(self) -> str:
        return "CURRENT_TIMESTAMP(6)"

    @staticmethod
    def _normalize_qid(qid: str | int) -> str:
        return f"Q{EvaluationCache._parse_qid(qid)}"

    async def update_recent_changes_last_revids(self, qids: dict[str | int, int]) -> int:
        return await creation_cache.upsert_recent_changes_last_revids(self, qids)

    async def clear_content_last_revids(self, qids: Sequence[str | int]) -> int:
        return await content_db_write.clear_content_last_revids(self, qids)

    async def upsert_content_deletion_events(self, events: Sequence[tuple[str | int, int, str, int]]) -> int:
        return await content_db_write.upsert_content_deletion_events(self, events)

    async def list_missing_creation_qids(self, limit: int | None = None) -> list[str]:
        return await creation_cache.list_missing_creation_qids(self, limit)

    async def list_stale_content_qids(self, limit: int | None = None) -> list[str]:
        return await content_db_read.list_stale_content_qids(self, limit)

    async def is_stale_content_qid(self, qid: str | int) -> bool | None:
        staleness = await self.get_content_staleness_for_qids([qid])
        return staleness.get(self._normalize_qid(qid))

    async def get_content_staleness_for_qids(
        self,
        qids: Sequence[str | int],
    ) -> dict[str, bool]:
        return await content_db_read.get_content_staleness_for_qids(self, qids)

    async def count_stale_content_qids(self) -> int:
        return await content_db_read.count_stale_content_qids(self)

    async def count_missing_creation_qids(self) -> int:
        return await creation_cache.count_missing_creation_qids(self)

    async def list_creator_report_rows(
        self, actor_id: int | Sequence[int], *, after: int, limit: int, before: int | None = None,
        start: datetime | None = None, end: datetime | None = None,
    ) -> list[tuple[str, str, int | None, bool]]:
        return await creation_cache.list_creator_report_rows(
            self, actor_id, after=after, before=before, limit=limit, start=start, end=end,
        )

    async def list_creation_metadata(
        self,
        *,
        start: str | None = None,
        end: str | None = None,
        creator_actor_ids: Sequence[object] | None = None,
    ) -> list[CreationMetadata]:
        return await creation_cache.list_creation_metadata(
            self,
            start=start,
            end=end,
            creator_actor_ids=creator_actor_ids,
        )

    async def get_creation_metadata_many(
        self,
        qids: Sequence[object],
    ) -> dict[str, CreationMetadata]:
        return await creation_cache.get_creation_metadata_many(self, qids)

    async def get(self, qid: QID) -> tuple[EvaluationResult | None, int | None, int | None]:
        await self.initialize()

        rows = await self.get_many([qid])
        row = rows.get(self._normalize_qid(qid))
        if row is None:
            return None, None, None
        return row, row.content_last_revid, row.recent_changes_last_revid

    async def get_many(self, qids: list[str | int]) -> dict[str, EvaluationResult]:
        return await content_db_read.get_many(self, qids)

    async def get_many_with_creation_metadata(
        self,
        qids: list[str | int],
    ) -> tuple[dict[str, EvaluationResult], dict[str, CreationMetadata]]:
        return await content_db_read.get_many_with_creation_metadata(self, qids)

    async def get_subscription_snapshots(
        self,
        qids: Sequence[str | int],
    ) -> dict[str, content_db_read.SubscriptionSnapshot]:
        return await content_db_read.get_subscription_snapshots(self, qids)

    async def list_qids(self) -> list[str]:
        return await content_db_read.list_qids(self)

    async def list_unknown_inlinks_qids(self, limit: int | None = None) -> list[str]:
        return await inlinks_report_db_read.list_unknown_inlinks_qids(self, limit)

    async def count_unknown_inlinks_qids(self) -> int:
        return await inlinks_report_db_read.count_unknown_inlinks_qids(self)

    async def list_known_inlinks_refresh_candidates(
        self,
        limit: int | None = None,
    ) -> list[tuple[str, str, int]]:
        return await inlinks_report_db_read.list_known_inlinks_refresh_candidates(self, limit)

    async def count_known_inlinks_refresh_candidates(self) -> int:
        return await inlinks_report_db_read.count_known_inlinks_refresh_candidates(self)

    async def list_inlinks_work_candidates(
        self,
        limit: int | None = None,
    ) -> list[tuple[str, int | None, int, bool]]:
        return await inlinks_db_read.list_inlinks_work_candidates(self, limit)

    async def count_inlinks_work_candidates(self) -> dict[str, int]:
        return await inlinks_db_read.count_inlinks_work_candidates(self)

    async def touch_inlinks_last_evaluated_many(
        self,
        qids: Sequence[str | int],
        *,
        inlinks_last_evaluated: datetime | int | float | str,
    ) -> int:
        await self.initialize()

        timestamp_value = _to_utc_datetime(inlinks_last_evaluated)
        if timestamp_value is None:
            raise ValueError(
                "inlinks_last_evaluated must be a UTC datetime, epoch seconds, or ISO-8601 value")

        normalized: list[int] = []
        seen: set[int] = set()
        for qid in qids:
            try:
                qid_num = self._parse_qid(qid)
            except ValueError:
                continue
            if qid_num in seen:
                continue
            seen.add(qid_num)
            normalized.append(qid_num)

        if not normalized:
            return 0

        started = time.perf_counter()
        updated = 0
        chunk_size = DEFAULT_WRITE_CHUNK_SIZE

        async with self._write_guard():
            async with self._connect() as db:
                for chunk_start in range(0, len(normalized), chunk_size):
                    chunk = normalized[chunk_start: chunk_start + chunk_size]
                    placeholders = ", ".join("?" for _ in chunk)
                    cursor = await db.execute(
                        f"""
                        UPDATE inlinks_cache
                        SET inlinks_last_evaluated = ?
                        WHERE qid IN ({placeholders})
                        RETURNING qid
                        """,
                        (timestamp_value, *chunk),
                    )
                    rows = await cursor.fetchall()
                    updated += len(rows)
                await db.commit()

        self._warn_slow_write(
            "touch_inlinks_last_evaluated_many", started, row_count=updated)
        return updated

    async def delete_inlinks_many(self, qids: Sequence[str | int]) -> int:
        await self.initialize()

        normalized: list[int] = []
        seen: set[int] = set()
        for qid in qids:
            try:
                qid_num = self._parse_qid(qid)
            except ValueError:
                continue
            if qid_num in seen:
                continue
            seen.add(qid_num)
            normalized.append(qid_num)

        if not normalized:
            return 0

        started = time.perf_counter()
        deleted = 0
        async with self._write_guard():
            async with self._connect() as db:
                for chunk in self._chunked(normalized):
                    placeholders = ", ".join("?" for _ in chunk)
                    cursor = await db.execute(
                        f"DELETE FROM inlinks_cache WHERE qid IN ({placeholders})",
                        chunk,
                    )
                    deleted += max(0, int(cursor.rowcount))
                await db.commit()

        self._warn_slow_write("delete_inlinks_many",
                              started, row_count=deleted)
        if deleted:
            await self.publish_cache_changes("inlinks", normalized)
        return deleted

    async def delete_content_many(self, qids: Sequence[str | int]) -> int:
        await self.initialize()

        normalized: list[int] = []
        seen: set[int] = set()
        for qid in qids:
            try:
                qid_num = self._parse_qid(qid)
            except ValueError:
                continue
            if qid_num in seen:
                continue
            seen.add(qid_num)
            normalized.append(qid_num)

        if not normalized:
            return 0

        started = time.perf_counter()
        deleted = 0
        async with self._write_guard():
            async with self._connect() as db:
                for chunk in self._chunked(normalized):
                    placeholders = ", ".join("?" for _ in chunk)
                    cursor = await db.execute(
                        f"DELETE FROM content_evaluation WHERE qid IN ({placeholders})",
                        chunk,
                    )
                    deleted += max(0, int(cursor.rowcount))
                await db.commit()

        self._warn_slow_write("delete_content_many", started, row_count=deleted)
        if deleted:
            await self.publish_cache_changes("content", normalized)
        return deleted

    async def stats(self) -> dict[str, int | None | str]:
        return await content_db_read.stats(self)

    async def breakdown(self) -> dict[str, Any]:
        return await content_db_read.breakdown(self)

    @staticmethod
    def _as_uint32(value: int, field_name: str) -> int:
        if not isinstance(value, int):
            raise ValueError(f"{field_name} must be an integer")
        if value < 0 or value > UINT32_MAX:
            raise ValueError(f"{field_name} must fit in uint32")
        return value

    @staticmethod
    def _as_uint64(value: int, field_name: str) -> int:
        if not isinstance(value, int):
            raise ValueError(f"{field_name} must be an integer")
        if value < 0 or value > 2**64 - 1:
            raise ValueError(f"{field_name} must fit in uint64")
        return value

    @staticmethod
    def _direct_criteria() -> tuple[NotabilityCriterion, ...]:
        return (
            NotabilityCriterion.N1,
            NotabilityCriterion.N2a,
            NotabilityCriterion.N2b,
            NotabilityCriterion.N3_INLINKS,
            NotabilityCriterion.N3_OSM,
            NotabilityCriterion.N3_WIKISUB,
            NotabilityCriterion.N3_SDC,
        )

    @classmethod
    def _parse_qid(cls, qid: str | int) -> int:
        if isinstance(qid, int):
            return cls._as_uint32(qid, "qid")

        if not isinstance(qid, str) or len(qid) < 2 or qid[0] != "Q" or not qid[1:].isdigit():
            raise ValueError(f"qid must look like Q42, got {qid!r}")

        return cls._as_uint32(int(qid[1:]), "qid")


async def reset_main_cache(
    main_cache: str | Path | None,
    *,
    sources: Sequence[str] | None = None,
    content_policy_updated_at: object | None = None,
) -> None:
    cache = EvaluationCache(
        main_cache) if main_cache is not None else EvaluationCache()
    await cache.initialize()

    if sources:
        normalized_sources = {str(source).strip().lower()
                              for source in sources if str(source).strip()}
        updated = await cache.reset_sources(sources)
        print(
            f"Reset {len(normalized_sources)} source(s) in the main cache ({updated} row(s) updated)")
        if content_policy_updated_at is not None:
            timestamp = await cache_state.set_content_policy_updated_at(cache, content_policy_updated_at)
            print(
                "Set content policy last-modified cutoff to "
                f"{timestamp.isoformat(timespec='microseconds').replace('+00:00', 'Z')}"
            )
        return

    if content_policy_updated_at is not None:
        timestamp = await cache_state.set_content_policy_updated_at(cache, content_policy_updated_at)
        print(
            "Set content policy last-modified cutoff to "
            f"{timestamp.isoformat(timespec='microseconds').replace('+00:00', 'Z')}"
        )
        return

    await cache.clear()
    await cache_state.clear_lookup_state(cache)

    print("Reset main cache and flushed work queue")

# Shared cache instance used across the application.


# Deprecated: use worker-local cache objects instead.
CACHE = EvaluationCache(events=RedisEventBus.from_env())
