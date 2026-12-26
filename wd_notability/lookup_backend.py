from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable
from dataclasses import dataclass
import logging
import math
import os
from pathlib import Path
import time
from typing import Protocol
from urllib.parse import quote

from wd_notability.db_env import (
    credentials_from_env,
    require_env_value,
)
from wd_notability.sql_audit import emit_sql_event
from warnings import deprecated


_logger = logging.getLogger(__name__)
UINT32_MAX = 2**32 - 1


def _finite_timeout_seconds(value: float, *, setting: str) -> float:
    timeout = float(value)
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"{setting} must be a finite positive number")
    return timeout


LOOKUP_QUERY_TIMEOUT_SECONDS = _finite_timeout_seconds(
    float(os.getenv("WD_NOTABILITY_LOOKUP_QUERY_TIMEOUT_SECONDS", "30")),
    setting="WD_NOTABILITY_LOOKUP_QUERY_TIMEOUT_SECONDS",
)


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


def _normalize_qid(value: object) -> str | None:
    text = _normalize_text(value)
    if text is None:
        return None
    if len(text) > 1 and text[0] == "Q" and text[1:].isdigit():
        try:
            if int(text[1:]) <= UINT32_MAX:
                return text
        except ValueError:
            return None
    return None


def _normalize_qid_int(value: object) -> int | None:
    if isinstance(value, int):
        return value if 0 <= value <= UINT32_MAX else None

    text = _normalize_text(value)
    if text is None:
        return None
    if len(text) > 1 and text[0] == "Q" and text[1:].isdigit():
        text = text[1:]
    elif not text.isdigit():
        return None

    try:
        qid = int(text)
    except ValueError:
        return None
    return qid if 0 <= qid <= UINT32_MAX else None


def _normalize_property_id(value: object) -> str | None:
    text = _normalize_text(value)
    if text is None:
        return None
    if len(text) > 1 and text[0] == "P" and text[1:].isdigit():
        return text
    return None


def _warn_dropped_rows(context: str, dropped: int, total: int | None = None) -> None:
    if dropped <= 0:
        return
    if total is None:
        _logger.warning(
            "Lookup cache %s dropped %d malformed row(s)", context, dropped)
        return
    _logger.warning(
        "Lookup cache %s dropped %d malformed row(s) out of %d", context, dropped, total)


def _normalize_qid_query_list(qids: Iterable[object]) -> tuple[list[str], int]:
    unique_qids = list(dict.fromkeys(qids))
    normalized: list[str] = []
    dropped = 0
    for qid in unique_qids:
        qid_text = _normalize_qid(qid)
        if qid_text is None:
            dropped += 1
            continue
        normalized.append(qid_text)
    return normalized, dropped


def _normalize_qid_query_int_list(qids: Iterable[object]) -> tuple[list[int], int]:
    unique_qids = list(dict.fromkeys(qids))
    normalized: list[int] = []
    dropped = 0
    seen: set[int] = set()
    for qid in unique_qids:
        qid_num = _normalize_qid_int(qid)
        if qid_num is None:
            dropped += 1
            continue
        if qid_num in seen:
            continue
        seen.add(qid_num)
        normalized.append(qid_num)
    return normalized, dropped


def _chunked(values: list[str], size: int) -> Iterable[list[str]]:
    for start in range(0, len(values), size):
        yield values[start: start + size]


def _qid_text_from_int(value: object) -> str | None:
    qid_num = _normalize_qid_int(value)
    if qid_num is None:
        return None
    return f"Q{qid_num}"


def _normalize_osm_tag(value: object) -> str | None:
    text = _normalize_text(value)
    if text is None:
        return None
    lowered = text.lower()
    if lowered == "wikidata" or lowered.endswith(":wikidata"):
        return text
    return None


def _taginfo_osm_url(tag: str, qid: str) -> str:
    return f"https://taginfo.openstreetmap.org/tags/{quote(tag, safe='')}={quote(qid, safe='')}"


@dataclass(frozen=True)
class LookupSnapshot:
    namespaces_by_site: dict[str, dict[str, int]]
    site_api_urls: dict[str, str]
    property_instances_by_qid: dict[str, set[str]]


class LookupBackend(ABC):
    @abstractmethod
    def validate_schema(self) -> None:
        raise NotImplementedError

    @abstractmethod
    def state_token(self) -> object | None:
        raise NotImplementedError

    @abstractmethod
    def load_snapshot(self) -> LookupSnapshot:
        raise NotImplementedError

    @abstractmethod
    @deprecated("Use worker-local methods instead")
    def get_osm_usage(self, qids: Iterable[str] | None = None) -> dict[str, dict[str, object]]:
        raise NotImplementedError

    @abstractmethod
    def get_sdc_usage(self, qids: Iterable[str] | None = None) -> dict[str, int]:
        raise NotImplementedError

    @abstractmethod
    def get_wiki_subscribers(self, qids: Iterable[str] | None = None) -> set[str]:
        raise NotImplementedError

    @abstractmethod
    def get_external_usage(self, qids: Iterable[str]) -> dict[str, dict[str, object]]:
        raise NotImplementedError

    @abstractmethod
    def replace_namespace_data(
        self,
        *,
        namespaces_by_site: dict[str, dict[str, int]],
        site_api_urls: dict[str, str],
    ) -> None:
        raise NotImplementedError

    @abstractmethod
    def replace_property_instances(self, property_instances_by_qid: dict[str, list[str] | set[str]]) -> None:
        raise NotImplementedError

    @abstractmethod
    @deprecated("Use worker-local methods instead")
    def replace_osm_usage(self, osm_usage_by_qid: dict[str, dict[str, object]]) -> None:
        raise NotImplementedError

    @abstractmethod
    @deprecated("Use worker-local methods instead")
    def replace_sdc_usage(self, sdc_usage_by_qid: dict[str, int]) -> None:
        raise NotImplementedError

    @abstractmethod
    @deprecated("Use worker-local methods instead")
    def replace_wiki_subscribers(self, wiki_subscribers: Iterable[str]) -> None:
        raise NotImplementedError

    @abstractmethod
    @deprecated("Use worker-local methods instead")
    def upsert_wiki_subscribers(self, wiki_subscribers: Iterable[str]) -> int:
        raise NotImplementedError

    @abstractmethod
    def get_lookup_state(self, key: str) -> str | None:
        raise NotImplementedError

    @abstractmethod
    def set_lookup_state(self, key: str, value: str) -> None:
        raise NotImplementedError

    @abstractmethod
    def assert_ready(self, required_property_qids: Iterable[str] = ()) -> None:
        raise NotImplementedError


class _DbConnection(Protocol):
    def cursor(self): ...
    def commit(self) -> None: ...
    def close(self) -> None: ...


def _params_count(params: object | None) -> int | None:
    if params is None:
        return 0
    try:
        return len(params)  # type: ignore[arg-type]
    except TypeError:
        return None


class _AuditedCursor:
    def __init__(self, cursor, *, database: str) -> None:
        self._cursor = cursor
        self._database = database

    def _run(self, operation: str, sql: object, params: object | None, *, many: bool):
        call_id = f"lookup-{time.monotonic_ns()}"
        started = time.perf_counter()
        params_count = _params_count(params)
        emit_sql_event(
            event="start",
            operation=operation,
            sql=sql,
            status="running",
            call_id=call_id,
            params_count=params_count,
            database=self._database,
        )
        try:
            method = self._cursor.executemany if many else self._cursor.execute
            result = method(sql, params) if params is not None else method(sql)
        except Exception as exc:
            emit_sql_event(
                event="error",
                operation=operation,
                sql=sql,
                status="error",
                call_id=call_id,
                duration_ms=(time.perf_counter() - started) * 1000,
                params_count=params_count,
                error=exc,
                database=self._database,
            )
            raise
        rowcount = getattr(self._cursor, "rowcount", None)
        emit_sql_event(
            event="finish",
            operation=operation,
            sql=sql,
            status="ok",
            call_id=call_id,
            duration_ms=(time.perf_counter() - started) * 1000,
            result_count=rowcount if isinstance(rowcount, int) and rowcount >= 0 else None,
            params_count=params_count,
            database=self._database,
        )
        return result

    def execute(self, sql, params=None):
        return self._run("lookup_execute", sql, params, many=False)

    def executemany(self, sql, params):
        return self._run("lookup_executemany", sql, params, many=True)

    def __enter__(self):
        self._cursor.__enter__()
        return self

    def __exit__(self, exc_type, exc, traceback):
        return self._cursor.__exit__(exc_type, exc, traceback)

    def __iter__(self):
        return iter(self._cursor)

    def __getattr__(self, name: str):
        return getattr(self._cursor, name)


class _AuditedConnection:
    def __init__(self, connection, *, database: str) -> None:
        self._connection = connection
        self._database = database

    def cursor(self, *args, **kwargs):
        return _AuditedCursor(
            self._connection.cursor(*args, **kwargs),
            database=self._database,
        )

    def __enter__(self):
        self._connection.__enter__()
        return self

    def __exit__(self, exc_type, exc, traceback):
        return self._connection.__exit__(exc_type, exc, traceback)

    def __getattr__(self, name: str):
        return getattr(self._connection, name)


class MariaDBLookupBackend(LookupBackend):
    """Toolforge-oriented MariaDB backend."""

    _QUERY_CHUNK_SIZE = 500
    _BINARY_TEXT_KEY = "VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"

    def __init__(
        self,
        database: str,
        *,
        readonly: bool = False,
    ) -> None:
        self.database = database
        self.host = require_env_value("TOOLSDB_HOST")
        self.port = int(require_env_value("TOOLSDB_PORT"))
        self.readonly = readonly

    @staticmethod
    def _pymysql_module():
        try:
            import pymysql  # type: ignore
        except ImportError as exc:  # pragma: no cover - optional production dependency
            raise RuntimeError(
                "MariaDB backend requires the optional 'pymysql' Python package."
            ) from exc
        return pymysql

    def _connect(self, *, query_timeout_seconds: float | None = None):
        pymysql = self._pymysql_module()
        credentials = credentials_from_env(
            "TOOLSDB_USER",
            "TOOLSDB_PASSWORD",
        )
        configured_timeout = (
            LOOKUP_QUERY_TIMEOUT_SECONDS
            if query_timeout_seconds is None
            else query_timeout_seconds
        )
        query_timeout = _finite_timeout_seconds(
            configured_timeout,
            setting="lookup query timeout",
        )
        connection = pymysql.connect(
            user=credentials.user,
            password=credentials.password,
            host=self.host,
            port=self.port,
            database=self.database,
            charset="utf8mb4",
            connect_timeout=min(10.0, query_timeout),
            read_timeout=query_timeout,
            write_timeout=query_timeout,
        )
        return _AuditedConnection(connection, database=self.database)

    def validate_schema(self) -> None:
        from wd_notability.lookup_schema_migrations import validate_lookup_schema

        validate_lookup_schema(self)

    def state_token(self) -> object | None:
        return None

    def load_snapshot(self) -> LookupSnapshot:
        with self._connect() as db:
            cursor = db.cursor()
            cursor.execute(
                "SELECT site_key, prefix, ns_id FROM namespace_prefixes")
            namespace_rows = cursor.fetchall()
            cursor.execute("SELECT site_key, api_url FROM site_api_urls")
            api_url_rows = cursor.fetchall()
            cursor.execute(
                "SELECT class_qid, property_qid FROM property_instances")
            property_rows = cursor.fetchall()

        namespaces_by_site: dict[str, dict[str, int]] = {}
        for site_key, prefix, ns_id in namespace_rows:
            site_key_text = _normalize_text(site_key)
            prefix_text = _normalize_text(prefix)
            if site_key_text is not None and prefix_text is not None and isinstance(ns_id, int):
                namespaces_by_site.setdefault(site_key_text, {})[
                    prefix_text.lower()] = ns_id

        site_api_urls: dict[str, str] = {}
        dropped_site_api_rows = 0
        for site_key, api_url in api_url_rows:
            site_key_text = _normalize_text(site_key)
            api_url_text = _normalize_text(api_url)
            if site_key_text is None or api_url_text is None:
                dropped_site_api_rows += 1
                continue
            site_api_urls[site_key_text] = api_url_text
        _warn_dropped_rows(
            "site_api_urls", dropped_site_api_rows, len(api_url_rows))

        property_instances_by_qid: dict[str, set[str]] = {}
        for class_qid, property_qid in property_rows:
            class_qid_text = _normalize_qid(class_qid)
            property_qid_text = _normalize_property_id(property_qid)
            if class_qid_text is not None and property_qid_text is not None:
                property_instances_by_qid.setdefault(
                    class_qid_text, set()).add(property_qid_text)

        return LookupSnapshot(
            namespaces_by_site=namespaces_by_site,
            site_api_urls=site_api_urls,
            property_instances_by_qid=property_instances_by_qid,
        )

    def get_osm_usage(self, qids: Iterable[str] | None = None) -> dict[str, dict[str, object]]:
        with self._connect() as db:
            cursor = db.cursor()
            if qids is None:
                cursor.execute(
                    "SELECT qid, tag, count FROM osm_usage_v2 ORDER BY qid, tag")
                rows = cursor.fetchall()
            else:
                qid_list, dropped_qids = _normalize_qid_query_int_list(qids)
                _warn_dropped_rows("osm_usage_v2 query qids",
                                   dropped_qids, dropped_qids + len(qid_list))
                if not qid_list:
                    return {}
                rows = []
                for chunk in _chunked(qid_list, self._QUERY_CHUNK_SIZE):
                    placeholders = ",".join("%s" for _ in chunk)
                    cursor.execute(
                        f"""
                        SELECT qid, tag, count
                        FROM osm_usage_v2
                        WHERE qid IN ({placeholders})
                        ORDER BY qid, tag
                        """,
                        chunk,
                    )
                    rows.extend(cursor.fetchall())

        osm_usage_by_qid: dict[str, dict[str, object]] = {}
        dropped_rows = 0
        for qid, tag, count in rows:
            qid_text = _qid_text_from_int(qid)
            tag_text = _normalize_osm_tag(tag)
            if qid_text is None or tag_text is None:
                dropped_rows += 1
                continue
            row = osm_usage_by_qid.setdefault(qid_text, {"count_all": 0, "tags": []})
            count_all_int = int(count or 0)
            row["count_all"] = int(row["count_all"]) + count_all_int
            tags = row.setdefault("tags", [])
            if isinstance(tags, list):
                tags.append({
                    "tag": tag_text,
                    "count_all": count_all_int,
                    "taginfo_url": _taginfo_osm_url(tag_text, qid_text),
                })
        _warn_dropped_rows("osm_usage_v2 query result", dropped_rows, len(rows))
        return osm_usage_by_qid

    def replace_namespace_data(
        self,
        *,
        namespaces_by_site: dict[str, dict[str, int]],
        site_api_urls: dict[str, str],
    ) -> None:
        self.validate_schema()
        with self._connect() as db:
            cursor = db.cursor()
            dropped_namespace_rows = 0
            namespace_rows_by_key: dict[tuple[str, str], int] = {}
            for site_key, mapping in namespaces_by_site.items():
                for prefix, ns_id in mapping.items():
                    if isinstance(site_key, str) and isinstance(prefix, str) and isinstance(ns_id, int):
                        row_key = (site_key, prefix.lower())
                        if row_key in namespace_rows_by_key:
                            dropped_namespace_rows += 1
                        namespace_rows_by_key[row_key] = int(ns_id)
                    else:
                        dropped_namespace_rows += 1
            dropped_site_rows = 0
            site_rows_by_key: dict[str, str] = {}
            for site_key, api_url in site_api_urls.items():
                if isinstance(site_key, str) and isinstance(api_url, str):
                    if site_key in site_rows_by_key:
                        dropped_site_rows += 1
                    site_rows_by_key[site_key] = api_url
                else:
                    dropped_site_rows += 1
            cursor.execute("START TRANSACTION")
            try:
                cursor.execute("DELETE FROM namespace_prefixes")
                cursor.execute("DELETE FROM site_api_urls")
                cursor.executemany(
                    "INSERT INTO namespace_prefixes (site_key, prefix, ns_id) VALUES (%s, %s, %s)",
                    [
                        (site_key, prefix, ns_id)
                        for (site_key, prefix), ns_id in sorted(namespace_rows_by_key.items())
                    ],
                )
                cursor.executemany(
                    "INSERT INTO site_api_urls (site_key, api_url) VALUES (%s, %s)",
                    sorted(site_rows_by_key.items()),
                )
                db.commit()
            except Exception:
                db.rollback()
                raise
            _warn_dropped_rows("namespace_prefixes write",
                               dropped_namespace_rows)
            _warn_dropped_rows("site_api_urls write", dropped_site_rows)

    def replace_property_instances(self, property_instances_by_qid: dict[str, list[str] | set[str]]) -> None:
        self.validate_schema()
        with self._connect() as db:
            cursor = db.cursor()
            dropped_property_rows = 0
            property_rows: list[tuple[str, str]] = []
            for class_qid, props in property_instances_by_qid.items():
                if not isinstance(class_qid, str):
                    dropped_property_rows += 1
                    continue
                valid_props: list[str] = []
                for prop in props:
                    if isinstance(prop, str) and prop.startswith("P"):
                        valid_props.append(prop)
                    else:
                        dropped_property_rows += 1
                property_rows.extend((class_qid, property_qid)
                                     for property_qid in sorted(set(valid_props)))
            cursor.execute("START TRANSACTION")
            try:
                cursor.execute("DELETE FROM property_instances")
                cursor.executemany(
                    "INSERT INTO property_instances (class_qid, property_qid) VALUES (%s, %s)",
                    property_rows,
                )
                db.commit()
            except Exception:
                db.rollback()
                raise
            _warn_dropped_rows("property_instances write",
                               dropped_property_rows)

    def replace_osm_usage(self, osm_usage_by_qid: dict[str, dict[str, object]]) -> None:
        with self._connect() as db:
            cursor = db.cursor()
            dropped_osm_rows = 0
            osm_rows: list[tuple[int, str, int]] = []
            for qid, row in osm_usage_by_qid.items():
                qid_num = _normalize_qid_int(qid)
                if qid_num is not None and isinstance(row, dict):
                    tags = row.get("tags")
                    if isinstance(tags, list) and tags:
                        for tag_row in tags:
                            if not isinstance(tag_row, dict):
                                dropped_osm_rows += 1
                                continue
                            tag_text = _normalize_osm_tag(tag_row.get("tag"))
                            if tag_text is None:
                                dropped_osm_rows += 1
                                continue
                            count_all_int = int(tag_row.get("count_all", row.get("count_all", 0)) or 0)
                            osm_rows.append((
                                qid_num,
                                tag_text,
                                count_all_int,
                            ))
                    else:
                        osm_rows.append((qid_num, "wikidata", int(row.get("count_all", 0))))
                else:
                    dropped_osm_rows += 1
            cursor.execute("START TRANSACTION")
            try:
                cursor.execute("DELETE FROM osm_usage_v2")
                cursor.executemany(
                    "INSERT INTO osm_usage_v2 (qid, tag, count) VALUES (%s, %s, %s)",
                    osm_rows,
                )
                db.commit()
            except Exception:
                db.rollback()
                raise
            _warn_dropped_rows("osm_usage_v2 write", dropped_osm_rows)

    def replace_sdc_usage(self, sdc_usage_by_qid: dict[str, int]) -> None:
        with self._connect() as db:
            cursor = db.cursor()
            dropped_sdc_rows = 0
            sdc_rows: list[tuple[int, int]] = []
            for qid, usage_count in sdc_usage_by_qid.items():
                qid_num = _normalize_qid_int(qid)
                if qid_num is not None:
                    sdc_rows.append((qid_num, int(usage_count)))
                else:
                    dropped_sdc_rows += 1
            cursor.execute("START TRANSACTION")
            try:
                cursor.execute("DELETE FROM sdc_usage")
                cursor.executemany(
                    "INSERT INTO sdc_usage (qid, usage_count) VALUES (%s, %s)",
                    sdc_rows,
                )
                db.commit()
            except Exception:
                db.rollback()
                raise
            _warn_dropped_rows("sdc_usage write", dropped_sdc_rows)

    def replace_wiki_subscribers(self, wiki_subscribers: Iterable[str]) -> None:
        with self._connect() as db:
            cursor = db.cursor()
            rows: list[tuple[int]] = []
            dropped_rows = 0
            seen: set[int] = set()
            for qid in wiki_subscribers:
                qid_num = _normalize_qid_int(qid)
                if qid_num is None:
                    dropped_rows += 1
                    continue
                if qid_num in seen:
                    continue
                seen.add(qid_num)
                rows.append((qid_num,))
            cursor.execute("START TRANSACTION")
            try:
                cursor.execute("DELETE FROM wiki_subscribers")
                cursor.executemany(
                    "INSERT INTO wiki_subscribers (qid) VALUES (%s)",
                    rows,
                )
                db.commit()
            except Exception:
                db.rollback()
                raise
            _warn_dropped_rows("wiki_subscribers write", dropped_rows)

    def upsert_wiki_subscribers(self, wiki_subscribers: Iterable[str]) -> int:
        rows: list[tuple[int]] = []
        dropped_rows = 0
        seen: set[int] = set()
        for qid in wiki_subscribers:
            qid_num = _normalize_qid_int(qid)
            if qid_num is None:
                dropped_rows += 1
                continue
            if qid_num in seen:
                continue
            seen.add(qid_num)
            rows.append((qid_num,))

        if not rows:
            _warn_dropped_rows("wiki_subscribers upsert", dropped_rows)
            return 0

        with self._connect() as db:
            cursor = db.cursor()
            cursor.executemany(
                """
                INSERT IGNORE INTO wiki_subscribers (qid)
                VALUES (%s)
                """,
                rows,
            )
            db.commit()

        _warn_dropped_rows("wiki_subscribers upsert", dropped_rows)
        return len(rows)

    @deprecated("Use worker-local methods instead")
    def get_wiki_subscribers(self, qids: Iterable[str] | None = None) -> set[str]:
        with self._connect() as db:
            cursor = db.cursor()
            if qids is None:
                cursor.execute("SELECT qid FROM wiki_subscribers")
                rows = cursor.fetchall()
            else:
                qid_list, dropped_qids = _normalize_qid_query_int_list(qids)
                _warn_dropped_rows("wiki_subscribers query qids",
                                   dropped_qids, dropped_qids + len(qid_list))
                if not qid_list:
                    return set()
                rows = []
                for chunk in _chunked(qid_list, self._QUERY_CHUNK_SIZE):
                    placeholders = ",".join("%s" for _ in chunk)
                    cursor.execute(
                        f"""
                        SELECT qid
                        FROM wiki_subscribers
                        WHERE qid IN ({placeholders})
                        ORDER BY qid
                        """,
                        chunk,
                    )
                    rows.extend(cursor.fetchall())

        wiki_subscribers: set[str] = set()
        for (qid,) in rows:
            qid_text = _qid_text_from_int(qid)
            if qid_text is not None:
                wiki_subscribers.add(qid_text)
        return wiki_subscribers

    @deprecated("Use worker-local methods instead")
    def get_external_usage(self, qids: Iterable[str]) -> dict[str, dict[str, object]]:
        qid_list, dropped_qids = _normalize_qid_query_int_list(qids)
        _warn_dropped_rows("external_usage query qids",
                           dropped_qids, dropped_qids + len(qid_list))
        if not qid_list:
            return {}

        external_usage = {
            f"Q{qid}": {"osm": None, "sdc": None, "wikisub": False}
            for qid in qid_list
        }
        with self._connect() as db:
            cursor = db.cursor()
            for chunk in _chunked(qid_list, self._QUERY_CHUNK_SIZE):
                placeholders = ",".join("%s" for _ in chunk)
                cursor.execute(
                    f"""
                    SELECT qid, SUM(count)
                    FROM osm_usage_v2
                    WHERE qid IN ({placeholders})
                    GROUP BY qid
                    """,
                    chunk,
                )
                for qid, count_all in cursor.fetchall():
                    qid_text = _qid_text_from_int(qid)
                    if qid_text is not None:
                        external_usage[qid_text]["osm"] = {
                            "count_all": int(count_all or 0)
                        }
                cursor.execute(
                    f"""
                    SELECT qid, usage_count
                    FROM sdc_usage
                    WHERE qid IN ({placeholders})
                    """,
                    chunk,
                )
                for qid, usage_count in cursor.fetchall():
                    qid_text = _qid_text_from_int(qid)
                    if qid_text is not None:
                        external_usage[qid_text]["sdc"] = int(usage_count or 0)
                cursor.execute(
                    f"""
                    SELECT qid
                    FROM wiki_subscribers
                    WHERE qid IN ({placeholders})
                    """,
                    chunk,
                )
                for (qid,) in cursor.fetchall():
                    qid_text = _qid_text_from_int(qid)
                    if qid_text is not None:
                        external_usage[qid_text]["wikisub"] = True
        return external_usage

    def get_lookup_state(self, key: str) -> str | None:
        with self._connect() as db:
            cursor = db.cursor()
            cursor.execute(
                "SELECT value FROM lookup_state WHERE `key` = %s",
                (key,),
            )
            row = cursor.fetchone()
        if row is None:
            return None
        return _normalize_text(row[0])

    def set_lookup_state(self, key: str, value: str) -> None:
        with self._connect() as db:
            cursor = db.cursor()
            cursor.execute(
                """
                INSERT INTO lookup_state (`key`, value)
                VALUES (%s, %s)
                ON DUPLICATE KEY UPDATE value = VALUES(value)
                """,
                (key, value),
            )
            db.commit()

    def get_sdc_usage(self, qids: Iterable[str] | None = None) -> dict[str, int]:
        with self._connect() as db:
            cursor = db.cursor()
            if qids is None:
                cursor.execute("SELECT qid, usage_count FROM sdc_usage")
                rows = cursor.fetchall()
            else:
                qid_list, dropped_qids = _normalize_qid_query_int_list(qids)
                _warn_dropped_rows("sdc_usage query qids",
                                   dropped_qids, dropped_qids + len(qid_list))
                if not qid_list:
                    return {}
                rows = []
                for chunk in _chunked(qid_list, self._QUERY_CHUNK_SIZE):
                    placeholders = ",".join("%s" for _ in chunk)
                    cursor.execute(
                        f"""
                        SELECT qid, usage_count
                        FROM sdc_usage
                        WHERE qid IN ({placeholders})
                        ORDER BY qid
                        """,
                        chunk,
                    )
                    rows.extend(cursor.fetchall())

        sdc_usage_by_qid: dict[str, int] = {}
        dropped_rows = 0
        for qid, usage_count in rows:
            qid_text = _qid_text_from_int(qid)
            if qid_text is None:
                dropped_rows += 1
                continue
            sdc_usage_by_qid[qid_text] = int(usage_count or 0)
        _warn_dropped_rows("sdc_usage query result", dropped_rows, len(rows))
        return sdc_usage_by_qid

    def assert_ready(self, required_property_qids: Iterable[str] = ()) -> None:
        with self._connect() as db:
            cursor = db.cursor()
            cursor.execute("SELECT COUNT(*) FROM namespace_prefixes")
            namespace_count = int(cursor.fetchone()[0] or 0)
            cursor.execute("SELECT COUNT(*) FROM site_api_urls")
            site_url_count = int(cursor.fetchone()[0] or 0)
            cursor.execute("SELECT COUNT(*) FROM wiki_subscribers")
            wiki_subscriber_count = int(cursor.fetchone()[0] or 0)

            missing_property_qids: list[str] = []
            for qid in required_property_qids:
                cursor.execute(
                    "SELECT COUNT(*) FROM property_instances WHERE class_qid = %s",
                    (qid,),
                )
                if int(cursor.fetchone()[0] or 0) == 0:
                    missing_property_qids.append(qid)

        if namespace_count == 0:
            raise RuntimeError(
                "Lookup cache database has no namespace prefixes.")
        if site_url_count == 0:
            raise RuntimeError("Lookup cache database has no site API URLs.")
        if wiki_subscriber_count == 0:
            raise RuntimeError(
                "Lookup cache database has no wiki subscriber rows.")
        if missing_property_qids:
            raise RuntimeError(
                "Lookup cache database is missing required property-instance rows for: "
                f"{', '.join(sorted(missing_property_qids))}."
            )


def create_lookup_backend(
    db_path: str | Path | None = None,
) -> LookupBackend:
    readonly = os.getenv("WD_NOTABILITY_LOOKUP_READONLY",
                         "0").strip().lower() in {"1", "true", "yes"}
    database = require_env_value("TOOLSDB_DATABASE")
    return MariaDBLookupBackend(database=database, readonly=readonly)
