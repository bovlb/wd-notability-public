from __future__ import annotations

import calendar
import os
import time
from contextlib import closing
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from wd_notability.replica_connection import connect_replica
from wd_notability.sql_audit import emit_sql_event


def _env_flag(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _is_qid(value: object) -> bool:
    return isinstance(value, str) and len(value) > 1 and value[0] == "Q" and value[1:].isdigit()


def _normalize_qid(value: object) -> str | None:
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(value, str):
        return None

    value = value.strip().upper()
    return value if _is_qid(value) else None


def _normalize_text(value: object) -> str | None:
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if value is None:
        return None
    if not isinstance(value, str):
        value = str(value)
    text = value.strip()
    return text or None


def _normalize_creators(creators: Iterable[object] | None) -> list[str]:
    if creators is None:
        return []
    deduped: list[str] = []
    seen: set[str] = set()
    for creator in creators:
        if not isinstance(creator, str):
            continue
        candidate = creator.strip()
        if not candidate or candidate in seen:
            continue
        seen.add(candidate)
        deduped.append(candidate)
    return deduped


def _mysql_timestamp_to_epoch_seconds(value: object) -> int | None:
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, datetime):
        dt = value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return int(calendar.timegm(dt.utctimetuple()))
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if len(text) != 14 or not text.isdigit():
        return None
    try:
        dt = datetime.strptime(text, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    except ValueError:
        return None
    return int(calendar.timegm(dt.utctimetuple()))


def _to_epoch_seconds(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, datetime):
        dt = value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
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


def _normalize_replica_timestamp_filter(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(value, str):
        return None

    text = value.strip()
    if not text:
        return None

    if len(text) == 14 and text.isdigit():
        return text

    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"

    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    else:
        dt = dt.astimezone(UTC)

    return dt.replace(microsecond=0).strftime("%Y%m%d%H%M%S")


@dataclass(slots=True, frozen=True)
class CreationsConfig:
    enabled: bool
    host: str
    port: int
    database: str
    defaults_file: Path

    @classmethod
    def from_env(cls) -> "CreationsConfig":
        defaults_file = Path(os.getenv("WD_NOTABILITY_CREATIONS_DEFAULTS_FILE", os.path.expanduser("~/replica.my.cnf")))
        has_replica_env = all(
            os.getenv(name)
            for name in ("REPLICADB_HOST", "REPLICADB_PORT", "REPLICADB_DATABASE")
        )
        return cls(
            enabled=_env_flag("WD_NOTABILITY_CREATIONS_ENABLED", default=has_replica_env),
            host=os.getenv("REPLICADB_HOST", ""),
            port=int(os.getenv("REPLICADB_PORT", "0") or 0),
            database=os.getenv("REPLICADB_DATABASE", ""),
            defaults_file=defaults_file,
        )


@dataclass(slots=True, frozen=True)
class CreationRow:
    qid: str
    creator: str
    creation_time: int


@dataclass(slots=True, frozen=True)
class CreationMetadata:
    qid: str
    creator_actor_id: int
    creation_time: int


@dataclass(slots=True, frozen=True)
class ActorMetadata:
    actor_id: int
    actor_name: str


class CreationStore:
    DEFAULT_WINDOW_DAYS = 1
    REPLICA_QUERY_TIMEOUT_SECONDS = float(
        os.environ.get("WD_NOTABILITY_CREATIONS_REPLICA_QUERY_TIMEOUT_SECONDS", "30.0")
    )

    def __init__(self) -> None:
        self._config = CreationsConfig.from_env()

    @classmethod
    def default_window(cls) -> tuple[str, str]:
        end = datetime.now(UTC)
        start = end - timedelta(days=cls.DEFAULT_WINDOW_DAYS)
        return (
            start.replace(microsecond=0).strftime("%Y%m%d%H%M%S"),
            end.replace(microsecond=0).strftime("%Y%m%d%H%M%S"),
        )

    @staticmethod
    def _pymysql_module():
        try:
            import pymysql  # type: ignore
        except ImportError as exc:  # pragma: no cover - optional production dependency
            raise RuntimeError("Creation population queries require the optional 'pymysql' package.") from exc
        return pymysql

    def _connect_replica(self):
        pymysql = self._pymysql_module()
        query_timeout = self.REPLICA_QUERY_TIMEOUT_SECONDS
        return connect_replica(
            pymysql,
            host=self._config.host,
            port=self._config.port,
            database=self._config.database,
            connect_timeout=min(10.0, query_timeout),
            read_timeout=query_timeout,
            write_timeout=query_timeout,
        )

    @staticmethod
    def _render_replica_sql(cursor, query: str, params: Sequence[object] | None) -> str:
        rendered = cursor.mogrify(query, params or ()) if hasattr(cursor, "mogrify") else query
        if isinstance(rendered, bytes):
            rendered = rendered.decode("utf-8", errors="replace")
        return str(rendered)

    @staticmethod
    def _audit_replica_event(
        *,
        event: str,
        operation: str,
        sql: str,
        call_id: str,
        started: float,
        params: Sequence[object] | None = None,
        result_count: int | None = None,
        error: BaseException | None = None,
        task_name: str,
        phase: str,
        database: str = "replica",
    ) -> None:
        extra: dict[str, object] = {
            "worker": "recent_changes",
            "task": task_name,
            "phase": phase,
        }
        if params is not None:
            extra["params"] = list(params)
        emit_sql_event(
            event=event,
            operation=operation,
            sql=sql,
            status="ok" if event == "finish" else "error" if event == "error" else "running",
            call_id=call_id,
            duration_ms=max(0.0, (time.perf_counter() - started) * 1000.0) if event != "start" else None,
            result_count=result_count,
            params_count=None if params is None else len(params),
            error=error,
            database=database,
            extra=extra,
        )

    def _fetch_actor_rows(
        self,
        *,
        query: str,
        params: Sequence[object],
        task_name: str,
        phase: str,
    ) -> list[tuple[int, str]]:
        if not self._config.enabled:
            raise RuntimeError("Creation population queries are disabled or unavailable")

        call_id = f"creation-actors-{time.monotonic_ns()}"
        connect_started = time.perf_counter()
        self._audit_replica_event(
            event="start",
            operation="replica_connect",
            sql="connect_replica",
            call_id=call_id,
            started=connect_started,
            task_name=task_name,
            phase=phase,
        )
        try:
            connection = self._connect_replica()
        except Exception as exc:  # noqa: BLE001
            self._audit_replica_event(
                event="error",
                operation="replica_connect",
                sql="connect_replica",
                call_id=call_id,
                started=connect_started,
                error=exc,
                task_name=task_name,
                phase=phase,
            )
            raise

        rows: list[tuple[int, str]] = []
        with closing(connection) as db:
            self._audit_replica_event(
                event="finish",
                operation="replica_connect",
                sql="connect_replica",
                call_id=call_id,
                started=connect_started,
                task_name=task_name,
                phase=phase,
            )
            cursor = db.cursor()
            rendered_query = self._render_replica_sql(cursor, query, params)
            query_started = time.perf_counter()
            self._audit_replica_event(
                event="start",
                operation="replica_execute",
                sql=rendered_query,
                call_id=call_id,
                started=query_started,
                params=params,
                task_name=task_name,
                phase=phase,
            )
            try:
                cursor.execute(query, params)
                rows = cursor.fetchall()
            except Exception as exc:  # noqa: BLE001
                self._audit_replica_event(
                    event="error",
                    operation="replica_execute",
                    sql=rendered_query,
                    call_id=call_id,
                    started=query_started,
                    params=params,
                    error=exc,
                    task_name=task_name,
                    phase=phase,
                )
                raise

        self._audit_replica_event(
            event="finish",
            operation="replica_execute",
            sql=rendered_query,
            call_id=call_id,
            started=query_started,
            params=params,
            result_count=len(rows),
            task_name=task_name,
            phase=phase,
        )
        normalized_rows: list[tuple[int, str]] = []
        for actor_id, actor_name in rows:
            try:
                actor_id_num = int(actor_id)
            except (TypeError, ValueError):
                continue
            if isinstance(actor_name, bytes):
                try:
                    actor_name = actor_name.decode("utf-8")
                except UnicodeDecodeError:
                    continue
            if not isinstance(actor_name, str):
                continue
            actor_name_text = actor_name.strip()
            if not actor_name_text:
                continue
            normalized_rows.append((actor_id_num, actor_name_text))
        return normalized_rows

    @staticmethod
    def _creator_filter_sql(creators: list[str], *, column: str) -> tuple[str, list[object]]:
        if not creators:
            return "", []
        placeholders = ", ".join(["%s"] * len(creators))
        return f" AND {column} IN ({placeholders})", list(creators)

    @staticmethod
    def _as_uint64(value: object, field_name: str) -> int:
        if not isinstance(value, int):
            raise ValueError(f"{field_name} must be an integer")
        if value < 0 or value > 2**64 - 1:
            raise ValueError(f"{field_name} must fit in uint64")
        return value

    def lookup_actor_ids(self, creators: list[str]) -> dict[str, int]:
        if not creators:
            return {}

        placeholders = ", ".join(["%s"] * len(creators))
        query = f"""
            SELECT actor_id, actor_name
            FROM actor
            WHERE actor_name IN ({placeholders})
        """
        rows = self._fetch_actor_rows(
            query=query,
            params=creators,
            task_name="recent_changes.actor_backfill",
            phase="lookup_actor_ids",
        )
        return {actor_name: actor_id for actor_id, actor_name in rows}

    def lookup_actor_names(self, actor_ids: list[int]) -> dict[int, str]:
        if not actor_ids:
            return {}

        unique_ids: list[int] = []
        seen: set[int] = set()
        for actor_id in actor_ids:
            try:
                actor_id_num = int(actor_id)
            except (TypeError, ValueError):
                continue
            if actor_id_num in seen:
                continue
            seen.add(actor_id_num)
            unique_ids.append(actor_id_num)

        if not unique_ids:
            return {}

        placeholders = ", ".join(["%s"] * len(unique_ids))
        query = f"""
            SELECT actor_id, actor_name
            FROM actor
            WHERE actor_id IN ({placeholders})
        """
        rows = self._fetch_actor_rows(
            query=query,
            params=unique_ids,
            task_name="recent_changes.actor_backfill",
            phase="lookup_actor_names",
        )
        return {actor_id: actor_name for actor_id, actor_name in rows}

    def fetch_actor_rename_rows(self, cursor_id: int, limit: int) -> list[tuple[int, str]]:
        """Return rename log IDs and former usernames in log order."""
        if limit < 1 or not self._config.enabled:
            return []
        return self._fetch_actor_rows(
            query="""
                SELECT log_id, log_title
                FROM logging
                WHERE log_type = 'renameuser'
                  AND log_namespace = 2
                  AND log_action IN ('', 'renameuser')
                  AND log_id > %s
                ORDER BY log_id ASC
                LIMIT %s
            """,
            params=(cursor_id, limit),
            task_name="recent_changes.actor_rename",
            phase="fetch_actor_rename_rows",
        )

    def fetch_actor_metadata_from_ids(self, actor_ids: Sequence[object]) -> list[ActorMetadata]:
        if not self._config.enabled:
            raise RuntimeError("Creation population queries are disabled or unavailable")

        normalized_ids: list[int] = []
        seen: set[int] = set()
        for actor_id in actor_ids:
            try:
                actor_id_num = self._as_uint64(actor_id, "actor_id")
            except ValueError:
                continue
            if actor_id_num in seen:
                continue
            seen.add(actor_id_num)
            normalized_ids.append(actor_id_num)

        if not normalized_ids:
            return []

        placeholders = ", ".join(["%s"] * len(normalized_ids))
        query = f"""
            SELECT actor_id, actor_name
            FROM actor
            WHERE actor_id IN ({placeholders})
        """
        rows = self._fetch_actor_rows(
            query=query,
            params=normalized_ids,
            task_name="recent_changes.actor_backfill",
            phase="fetch_actor_metadata_from_ids",
        )
        return [ActorMetadata(actor_id=actor_id, actor_name=actor_name) for actor_id, actor_name in rows]

    def fetch_actor_metadata_from_names(self, actor_names: Sequence[object]) -> list[ActorMetadata]:
        if not self._config.enabled:
            raise RuntimeError("Creation population queries are disabled or unavailable")

        normalized_names: list[str] = []
        seen: set[str] = set()
        for actor_name in actor_names:
            actor_name_text = _normalize_text(actor_name)
            if actor_name_text is None or actor_name_text in seen:
                continue
            seen.add(actor_name_text)
            normalized_names.append(actor_name_text)

        if not normalized_names:
            return []

        placeholders = ", ".join(["%s"] * len(normalized_names))
        query = f"""
            SELECT actor_id, actor_name
            FROM actor
            WHERE actor_name IN ({placeholders})
        """
        rows = self._fetch_actor_rows(
            query=query,
            params=normalized_names,
            task_name="recent_changes.actor_rename",
            phase="fetch_actor_metadata_from_names",
        )
        return [ActorMetadata(actor_id=actor_id, actor_name=actor_name) for actor_id, actor_name in rows]

    def fetch_creations(
        self,
        *,
        start: str | None = None,
        end: str | None = None,
        creators: Iterable[object] | None = None,
    ) -> list[CreationRow]:
        if not self._config.enabled:
            raise RuntimeError("Creation population queries are disabled or unavailable")

        if isinstance(start, str) and not start.strip():
            start = None
        if isinstance(end, str) and not end.strip():
            end = None
        if start is None or end is None:
            default_start, default_end = self.default_window()
            start = default_start if start is None else start
            end = default_end if end is None else end

        start_ts = _normalize_replica_timestamp_filter(start)
        end_ts = _normalize_replica_timestamp_filter(end)
        creator_list = _normalize_creators(creators)
        creator_actor_ids = self.lookup_actor_ids(creator_list)
        if creator_list and not creator_actor_ids:
            print(f"No actor IDs found for creators: {creator_list}")
            return []

        current_creator_filter_sql, current_creator_params = self._creator_filter_sql(
            list(creator_actor_ids.values()),
            column="r.rev_actor",
        )
        archive_creator_filter_sql, archive_creator_params = self._creator_filter_sql(
            list(creator_actor_ids.values()),
            column="a.ar_actor",
        )

        current_where = "WHERE p.page_namespace = 0 AND r.rev_parent_id = 0"
        archive_where = "WHERE a.ar_namespace = 0 AND a.ar_parent_id = 0"
        current_time_clauses: list[str] = []
        archive_time_clauses: list[str] = []
        if start_ts is not None:
            current_time_clauses.append("r.rev_timestamp >= %s")
            archive_time_clauses.append("a.ar_timestamp >= %s")
        if end_ts is not None:
            current_time_clauses.append("r.rev_timestamp < %s")
            archive_time_clauses.append("a.ar_timestamp < %s")
        current_time_suffix = f" AND {' AND '.join(current_time_clauses)}" if current_time_clauses else ""
        archive_time_suffix = f" AND {' AND '.join(archive_time_clauses)}" if archive_time_clauses else ""

        current_sql = f"""
            SELECT
                p.page_title AS qid,
                act.actor_name AS creator,
                r.rev_timestamp AS creation_time
            FROM page p
            JOIN revision r
              ON r.rev_page = p.page_id
            JOIN actor act
              ON act.actor_id = r.rev_actor
            {current_where}
            {current_time_suffix}
            {current_creator_filter_sql}
            ORDER BY r.rev_timestamp ASC, p.page_title ASC
        """
        archive_sql = f"""
            SELECT
                a.ar_title AS qid,
                act.actor_name AS creator,
                a.ar_timestamp AS creation_time
            FROM archive a
            JOIN actor act
              ON act.actor_id = a.ar_actor
            {archive_where}
            {archive_time_suffix}
            {archive_creator_filter_sql}
            ORDER BY a.ar_timestamp ASC, a.ar_title ASC
        """

        rows: list[CreationRow] = []
        with closing(self._connect_replica()) as db:
            cursor = db.cursor()
            current_params: list[object] = []
            archive_params: list[object] = []
            if start_ts is not None:
                current_params.append(start_ts)
                archive_params.append(start_ts)
            if end_ts is not None:
                current_params.append(end_ts)
                archive_params.append(end_ts)
            current_params.extend(current_creator_params)
            archive_params.extend(archive_creator_params)

            for query, query_params in ((current_sql, current_params), (archive_sql, archive_params)):
                debug_query = cursor.mogrify(query, query_params) if hasattr(cursor, "mogrify") else query
                print(f"Executing creation fetch query:\n{debug_query}")
                cursor.execute(query, query_params)
                for qid, creator, creation_time in cursor.fetchall():
                    normalized_qid = _normalize_qid(qid)
                    if normalized_qid is None:
                        continue
                    creator_text = _normalize_text(creator)
                    creation_time_epoch = _mysql_timestamp_to_epoch_seconds(creation_time)
                    if not creator_text or creation_time_epoch is None:
                        continue
                    rows.append(
                        CreationRow(
                            qid=normalized_qid,
                            creator=creator_text,
                            creation_time=creation_time_epoch,
                        )
                    )

        rows.sort(key=lambda row: (row.creation_time, row.qid))
        return rows

    def fetch_creation_metadata_for_creators(
        self,
        *,
        start: str | None = None,
        end: str | None = None,
        creators: Iterable[object] | None = None,
    ) -> list[CreationMetadata]:
        if not self._config.enabled:
            raise RuntimeError("Creation population queries are disabled or unavailable")

        if isinstance(start, str) and not start.strip():
            start = None
        if isinstance(end, str) and not end.strip():
            end = None
        if start is None or end is None:
            default_start, default_end = self.default_window()
            start = default_start if start is None else start
            end = default_end if end is None else end

        start_ts = _normalize_replica_timestamp_filter(start)
        end_ts = _normalize_replica_timestamp_filter(end)
        creator_list = _normalize_creators(creators)
        creator_actor_ids = self.lookup_actor_ids(creator_list)
        if creator_list and not creator_actor_ids:
            print(f"No actor IDs found for creators: {creator_list}")
            return []

        current_creator_filter_sql, current_creator_params = self._creator_filter_sql(
            list(creator_actor_ids.values()),
            column="r.rev_actor",
        )
        archive_creator_filter_sql, archive_creator_params = self._creator_filter_sql(
            list(creator_actor_ids.values()),
            column="a.ar_actor",
        )

        current_where = "WHERE p.page_namespace = 0 AND r.rev_parent_id = 0"
        archive_where = "WHERE a.ar_namespace = 0 AND a.ar_parent_id = 0"
        current_time_clauses: list[str] = []
        archive_time_clauses: list[str] = []
        if start_ts is not None:
            current_time_clauses.append("r.rev_timestamp >= %s")
            archive_time_clauses.append("a.ar_timestamp >= %s")
        if end_ts is not None:
            current_time_clauses.append("r.rev_timestamp < %s")
            archive_time_clauses.append("a.ar_timestamp < %s")
        current_time_suffix = f" AND {' AND '.join(current_time_clauses)}" if current_time_clauses else ""
        archive_time_suffix = f" AND {' AND '.join(archive_time_clauses)}" if archive_time_clauses else ""

        current_sql = f"""
            SELECT
                p.page_title AS qid,
                r.rev_actor AS creator_actor_id,
                r.rev_timestamp AS creation_time
            FROM page p
            JOIN revision r
              ON r.rev_page = p.page_id
            {current_where}
            {current_time_suffix}
            {current_creator_filter_sql}
            ORDER BY r.rev_timestamp ASC, p.page_title ASC
        """
        archive_sql = f"""
            SELECT
                a.ar_title AS qid,
                a.ar_actor AS creator_actor_id,
                a.ar_timestamp AS creation_time
            FROM archive a
            {archive_where}
            {archive_time_suffix}
            {archive_creator_filter_sql}
            ORDER BY a.ar_timestamp ASC, a.ar_title ASC
        """

        rows: list[CreationMetadata] = []
        with closing(self._connect_replica()) as db:
            cursor = db.cursor()
            current_params: list[object] = []
            archive_params: list[object] = []
            if start_ts is not None:
                current_params.append(start_ts)
                archive_params.append(start_ts)
            if end_ts is not None:
                current_params.append(end_ts)
                archive_params.append(end_ts)
            current_params.extend(current_creator_params)
            archive_params.extend(archive_creator_params)

            for query, query_params in ((current_sql, current_params), (archive_sql, archive_params)):
                debug_query = cursor.mogrify(query, query_params) if hasattr(cursor, "mogrify") else query
                print(f"Executing creation metadata fetch query:\n{debug_query}")
                cursor.execute(query, query_params)
                for qid, creator_actor_id, creation_time in cursor.fetchall():
                    normalized_qid = _normalize_qid(qid)
                    if normalized_qid is None:
                        continue
                    creation_time_epoch = _mysql_timestamp_to_epoch_seconds(creation_time)
                    if creation_time_epoch is None:
                        continue
                    try:
                        creator_actor_id_num = int(creator_actor_id)
                    except (TypeError, ValueError):
                        continue
                    rows.append(
                        CreationMetadata(
                            qid=normalized_qid,
                            creator_actor_id=creator_actor_id_num,
                            creation_time=creation_time_epoch,
                        )
                    )

        rows.sort(key=lambda row: (row.creation_time, row.qid))
        return rows

    def fetch_creation_metadata_many(self, qids: Iterable[object]) -> list[CreationMetadata]:
        if not self._config.enabled:
            raise RuntimeError("Creation population queries are disabled or unavailable")

        normalized_qids = []
        seen: set[str] = set()
        for qid in qids:
            normalized_qid = _normalize_qid(qid)
            if normalized_qid is None or normalized_qid in seen:
                continue
            seen.add(normalized_qid)
            normalized_qids.append(normalized_qid)

        if not normalized_qids:
            return []

        rows_by_qid: dict[str, CreationMetadata] = {}
        chunk_size = 500

        with closing(self._connect_replica()) as db:
            cursor = db.cursor()
            for start in range(0, len(normalized_qids), chunk_size):
                chunk = normalized_qids[start : start + chunk_size]
                placeholders = ", ".join(["%s"] * len(chunk))

                current_sql = f"""
                    SELECT
                        p.page_title AS qid,
                        r.rev_actor AS creator_actor_id,
                        r.rev_timestamp AS creation_time
                    FROM page p
                    JOIN revision r
                      ON r.rev_page = p.page_id
                     AND r.rev_parent_id = 0
                    WHERE p.page_namespace = 0
                      AND p.page_title IN ({placeholders})
                    ORDER BY r.rev_timestamp ASC, p.page_title ASC
                """
                archive_sql = f"""
                    SELECT
                        a.ar_title AS qid,
                        a.ar_actor AS creator_actor_id,
                        a.ar_timestamp AS creation_time
                    FROM archive a
                    WHERE a.ar_namespace = 0
                      AND a.ar_parent_id = 0
                      AND a.ar_title IN ({placeholders})
                    ORDER BY a.ar_timestamp ASC, a.ar_title ASC
                """

                for query in (current_sql, archive_sql):
                    cursor.execute(query, chunk)
                    for qid, creator_actor_id, creation_time in cursor.fetchall():
                        normalized_qid = _normalize_qid(qid)
                        if normalized_qid is None:
                            continue
                        creation_time_epoch = _mysql_timestamp_to_epoch_seconds(creation_time)
                        if creation_time_epoch is None:
                            continue
                        try:
                            creator_actor_id_num = int(creator_actor_id)
                        except (TypeError, ValueError):
                            continue
                        previous = rows_by_qid.get(normalized_qid)
                        if previous is None or creation_time_epoch < previous.creation_time:
                            rows_by_qid[normalized_qid] = CreationMetadata(
                                qid=normalized_qid,
                                creator_actor_id=creator_actor_id_num,
                                creation_time=creation_time_epoch,
                            )

        return sorted(rows_by_qid.values(), key=lambda row: (row.creation_time, row.qid))

    def _bootstrap_creation_cursor(self, *, table_name: str, id_column: str, parent_column: str) -> int:
        if not self._config.enabled:
            return 0
        allowed_sources = {
            ("revision", "rev_id", "rev_parent_id"): "revision_creation.backfill",
            ("archive", "ar_id", "ar_parent_id"): "archive_creation.backfill",
        }
        task_name = allowed_sources.get((table_name, id_column, parent_column))
        if task_name is None:
            raise ValueError("unsupported creation cursor source")

        query = f"""
            SELECT COALESCE(MAX({id_column}), 0) + 1
            FROM {table_name}
            WHERE {parent_column} = 0
        """
        connect_call_id = f"creation-bootstrap-connect-{time.monotonic_ns()}"
        query_call_id = f"creation-bootstrap-query-{time.monotonic_ns()}"
        connect_started = time.perf_counter()
        self._audit_replica_event(
            event="start",
            operation="replica_connect",
            sql="connect_replica",
            call_id=connect_call_id,
            started=connect_started,
            task_name=task_name,
            phase="bootstrap_creation_cursor",
        )
        try:
            connection = self._connect_replica()
        except Exception as exc:  # noqa: BLE001
            self._audit_replica_event(
                event="error",
                operation="replica_connect",
                sql="connect_replica",
                call_id=connect_call_id,
                started=connect_started,
                error=exc,
                task_name=task_name,
                phase="bootstrap_creation_cursor",
            )
            raise
        with closing(connection) as db:
            self._audit_replica_event(
                event="finish",
                operation="replica_connect",
                sql="connect_replica",
                call_id=connect_call_id,
                started=connect_started,
                task_name=task_name,
                phase="bootstrap_creation_cursor",
            )
            cursor = db.cursor()
            query_started = time.perf_counter()
            self._audit_replica_event(
                event="start",
                operation="replica_execute",
                sql=query,
                call_id=query_call_id,
                started=query_started,
                task_name=task_name,
                phase="bootstrap_creation_cursor",
            )
            try:
                cursor.execute(query)
                row = cursor.fetchone()
            except Exception as exc:  # noqa: BLE001
                self._audit_replica_event(
                    event="error",
                    operation="replica_execute",
                    sql=query,
                    call_id=query_call_id,
                    started=query_started,
                    error=exc,
                    task_name=task_name,
                    phase="bootstrap_creation_cursor",
                )
                raise
        self._audit_replica_event(
            event="finish",
            operation="replica_execute",
            sql=query,
            call_id=query_call_id,
            started=query_started,
            result_count=1 if row is not None else 0,
            task_name=task_name,
            phase="bootstrap_creation_cursor",
        )
        if not row or row[0] is None:
            raise RuntimeError(f"{table_name} creation cursor query returned no value")
        try:
            return max(1, int(row[0]))
        except (TypeError, ValueError) as exc:
            raise RuntimeError(f"{table_name} creation cursor query returned an invalid value") from exc

    def bootstrap_revision_creation_cursor(self) -> int:
        return self._bootstrap_creation_cursor(
            table_name="revision",
            id_column="rev_id",
            parent_column="rev_parent_id",
        )

    def bootstrap_archive_creation_cursor(self) -> int:
        return self._bootstrap_creation_cursor(
            table_name="archive",
            id_column="ar_id",
            parent_column="ar_parent_id",
        )

    def count_revision_creation_backlog(self, *, start_rev_id: int) -> int:
        if not self._config.enabled:
            return 0

        query = """
            SELECT COUNT(*)
            FROM revision
            WHERE rev_parent_id = 0
              AND rev_id < %s
        """
        with closing(self._connect_replica()) as db:
            cursor = db.cursor()
            cursor.execute(query, (max(0, int(start_rev_id)),))
            row = cursor.fetchone()
        if not row or row[0] is None:
            return 0
        try:
            return max(0, int(row[0]))
        except (TypeError, ValueError):
            return 0

    def count_archive_creation_backlog(self, *, start_ar_id: int) -> int:
        if not self._config.enabled:
            return 0

        query = """
            SELECT COUNT(*)
            FROM archive
            WHERE ar_parent_id = 0
              AND ar_id < %s
        """
        with closing(self._connect_replica()) as db:
            cursor = db.cursor()
            cursor.execute(query, (max(0, int(start_ar_id)),))
            row = cursor.fetchone()
        if not row or row[0] is None:
            return 0
        try:
            return max(0, int(row[0]))
        except (TypeError, ValueError):
            return 0

    def fetch_creation_metadata_from_revisions(
        self,
        *,
        start_rev_id: int,
        limit: int = 1000,
    ) -> tuple[list[CreationMetadata], int | None]:
        if not self._config.enabled:
            raise RuntimeError("Creation population queries are disabled or unavailable")

        cursor_rev_id = max(0, int(start_rev_id))
        if limit < 1:
            return [], None

        query = """
            SELECT
                r.rev_id,
                p.page_title AS qid,
                r.rev_actor AS creator_actor_id,
                r.rev_timestamp AS creation_time
            FROM revision r
            STRAIGHT_JOIN page p
              ON p.page_id = r.rev_page
            WHERE p.page_namespace = 0
              AND r.rev_parent_id = 0
              AND r.rev_id < %s
            ORDER BY r.rev_id DESC
            LIMIT %s
        """

        rows: list[CreationMetadata] = []
        last_rev_id: int | None = None
        call_id = f"creation-revisions-{time.monotonic_ns()}"
        connect_call_id = f"creation-connect-{time.monotonic_ns()}"
        connect_started = time.perf_counter()
        self._audit_replica_event(
            event="start",
            operation="replica_connect",
            sql="connect_replica",
            call_id=connect_call_id,
            started=connect_started,
            task_name="revision_creation.backfill",
            phase="fetch_creation_metadata_from_revisions",
        )
        try:
            connection = self._connect_replica()
        except Exception as exc:  # noqa: BLE001
            self._audit_replica_event(
                event="error",
                operation="replica_connect",
                sql="connect_replica",
                call_id=connect_call_id,
                started=connect_started,
                error=exc,
                task_name="revision_creation.backfill",
                phase="fetch_creation_metadata_from_revisions",
            )
            raise
        with closing(connection) as db:
            self._audit_replica_event(
                event="finish",
                operation="replica_connect",
                sql="connect_replica",
                call_id=connect_call_id,
                started=connect_started,
                task_name="revision_creation.backfill",
                phase="fetch_creation_metadata_from_revisions",
            )
            cursor = db.cursor()
            query_params = (cursor_rev_id, limit)
            rendered_query = self._render_replica_sql(cursor, query, query_params)
            started = time.perf_counter()
            self._audit_replica_event(
                event="start",
                operation="replica_execute",
                sql=rendered_query,
                call_id=call_id,
                started=started,
                params=query_params,
                task_name="revision_creation.backfill",
                phase="fetch_creation_metadata_from_revisions",
            )
            try:
                cursor.execute(query, query_params)
                rows_data = cursor.fetchall()
            except Exception as exc:  # noqa: BLE001
                self._audit_replica_event(
                    event="error",
                    operation="replica_execute",
                    sql=rendered_query,
                    call_id=call_id,
                    started=started,
                    params=query_params,
                    error=exc,
                    task_name="revision_creation.backfill",
                    phase="fetch_creation_metadata_from_revisions",
                )
                raise
        self._audit_replica_event(
            event="finish",
            operation="replica_execute",
            sql=rendered_query,
            call_id=call_id,
            started=started,
            params=query_params,
            result_count=len(rows_data),
            task_name="revision_creation.backfill",
            phase="fetch_creation_metadata_from_revisions",
        )
        for rev_id, qid, creator_actor_id, creation_time in rows_data:
            try:
                last_rev_id = int(rev_id)
            except (TypeError, ValueError):
                pass
            normalized_qid = _normalize_qid(qid)
            if normalized_qid is None:
                continue
            creation_time_epoch = _mysql_timestamp_to_epoch_seconds(creation_time)
            if creation_time_epoch is None:
                continue
            try:
                creator_actor_id_num = int(creator_actor_id)
            except (TypeError, ValueError):
                continue
            rows.append(
                CreationMetadata(
                    qid=normalized_qid,
                    creator_actor_id=creator_actor_id_num,
                    creation_time=creation_time_epoch,
                )
            )

        rows.sort(key=lambda row: (row.creation_time, row.qid))
        return rows, last_rev_id

    def fetch_creation_metadata_from_archives(
        self,
        *,
        start_ar_id: int,
        limit: int = 1000,
    ) -> tuple[list[CreationMetadata], int | None]:
        if not self._config.enabled:
            raise RuntimeError("Creation population queries are disabled or unavailable")

        cursor_ar_id = max(0, int(start_ar_id))
        if limit < 1:
            return [], None

        query = """
            SELECT
                a.ar_id,
                a.ar_title AS qid,
                a.ar_actor AS creator_actor_id,
                a.ar_timestamp AS creation_time
            FROM archive a
            WHERE a.ar_namespace = 0
              AND a.ar_parent_id = 0
              AND a.ar_id < %s
            ORDER BY a.ar_id DESC
            LIMIT %s
        """

        rows: list[CreationMetadata] = []
        last_ar_id: int | None = None
        call_id = f"creation-archives-{time.monotonic_ns()}"
        connect_call_id = f"creation-connect-{time.monotonic_ns()}"
        connect_started = time.perf_counter()
        self._audit_replica_event(
            event="start",
            operation="replica_connect",
            sql="connect_replica",
            call_id=connect_call_id,
            started=connect_started,
            task_name="archive_creation.backfill",
            phase="fetch_creation_metadata_from_archives",
        )
        try:
            connection = self._connect_replica()
        except Exception as exc:  # noqa: BLE001
            self._audit_replica_event(
                event="error",
                operation="replica_connect",
                sql="connect_replica",
                call_id=connect_call_id,
                started=connect_started,
                error=exc,
                task_name="archive_creation.backfill",
                phase="fetch_creation_metadata_from_archives",
            )
            raise
        with closing(connection) as db:
            self._audit_replica_event(
                event="finish",
                operation="replica_connect",
                sql="connect_replica",
                call_id=connect_call_id,
                started=connect_started,
                task_name="archive_creation.backfill",
                phase="fetch_creation_metadata_from_archives",
            )
            cursor = db.cursor()
            query_params = (cursor_ar_id, limit)
            rendered_query = self._render_replica_sql(cursor, query, query_params)
            started = time.perf_counter()
            self._audit_replica_event(
                event="start",
                operation="replica_execute",
                sql=rendered_query,
                call_id=call_id,
                started=started,
                params=query_params,
                task_name="archive_creation.backfill",
                phase="fetch_creation_metadata_from_archives",
            )
            try:
                cursor.execute(query, query_params)
                rows_data = cursor.fetchall()
            except Exception as exc:  # noqa: BLE001
                self._audit_replica_event(
                    event="error",
                    operation="replica_execute",
                    sql=rendered_query,
                    call_id=call_id,
                    started=started,
                    params=query_params,
                    error=exc,
                    task_name="archive_creation.backfill",
                    phase="fetch_creation_metadata_from_archives",
                )
                raise
        self._audit_replica_event(
            event="finish",
            operation="replica_execute",
            sql=rendered_query,
            call_id=call_id,
            started=started,
            params=query_params,
            result_count=len(rows_data),
            task_name="archive_creation.backfill",
            phase="fetch_creation_metadata_from_archives",
        )
        for ar_id, qid, creator_actor_id, creation_time in rows_data:
            try:
                last_ar_id = int(ar_id)
            except (TypeError, ValueError):
                pass
            normalized_qid = _normalize_qid(qid)
            if normalized_qid is None:
                continue
            creation_time_epoch = _mysql_timestamp_to_epoch_seconds(creation_time)
            if creation_time_epoch is None:
                continue
            try:
                creator_actor_id_num = int(creator_actor_id)
            except (TypeError, ValueError):
                continue
            rows.append(
                CreationMetadata(
                    qid=normalized_qid,
                    creator_actor_id=creator_actor_id_num,
                    creation_time=creation_time_epoch,
                )
            )

        rows.sort(key=lambda row: (row.creation_time, row.qid))
        return rows, last_ar_id


CREATIONS = CreationStore()
