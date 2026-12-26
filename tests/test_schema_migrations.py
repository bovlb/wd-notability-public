from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from wd_notability.evaluation_cache import EvaluationCache
from wd_notability import cache_state
from wd_notability.schema_migrations import (
    CREATION_TABLES_MIGRATION,
    NULLABLE_INLINKS_COUNT_MIGRATION,
    REQUIRED_CREATION_TABLES,
    apply_main_cache_migrations,
    validate_main_cache_schema,
)


class FakeCursor:
    def __init__(self, row=None):
        self.row = row

    async def fetchone(self):
        return self.row

    async def close(self):
        return None


class FakeMigrationDB:
    def __init__(self):
        self.applied: set[str] = set()
        self.sql: list[str] = []
        self.commits = 0

    async def execute(self, sql: str, params=None):
        normalized = " ".join(sql.split())
        self.sql.append(normalized)
        if normalized.startswith("SELECT GET_LOCK"):
            return FakeCursor((1,))
        if normalized.startswith("SELECT RELEASE_LOCK"):
            return FakeCursor((1,))
        if normalized.startswith("SHOW TABLES LIKE"):
            table_name = str(params[0])
            created = any(
                f"CREATE TABLE IF NOT EXISTS {table_name}" in statement
                for statement in self.sql
            )
            return FakeCursor((table_name,) if created else None)
        if normalized.startswith("SELECT 1 FROM schema_migrations"):
            migration_id = str(params[0])
            return FakeCursor((1,) if migration_id in self.applied else None)
        if normalized.startswith("INSERT INTO schema_migrations"):
            self.applied.add(str(params[0]))
        return FakeCursor()

    async def commit(self):
        self.commits += 1


class FakeCache:
    def __init__(self, db):
        self.db = db

    @asynccontextmanager
    async def _connect(self):
        yield self.db


@pytest.mark.asyncio
async def test_main_cache_migrations_are_idempotent_and_leave_legacy_data_alone():
    db = FakeMigrationDB()
    cache = FakeCache(db)

    assert await apply_main_cache_migrations(cache) == [
        CREATION_TABLES_MIGRATION,
        NULLABLE_INLINKS_COUNT_MIGRATION,
    ]
    assert await apply_main_cache_migrations(cache) == []

    migration_sql = "\n".join(db.sql).upper()
    assert "DROP " not in migration_sql
    alters = [sql.upper() for sql in db.sql if sql.startswith("ALTER ")]
    assert alters == [
        "ALTER TABLE INLINKS_CACHE MODIFY COLUMN INLINKS_COUNT BIGINT UNSIGNED NULL DEFAULT NULL",
    ]
    assert "RECENT_CHANGES_CACHE" not in migration_sql
    for table_name in REQUIRED_CREATION_TABLES:
        assert f"CREATE TABLE IF NOT EXISTS {table_name.upper()}" in migration_sql


@pytest.mark.asyncio
async def test_schema_validation_reports_missing_tables():
    class MissingTablesDB:
        async def execute(self, sql: str, params=None):
            return FakeCursor(None)

    with pytest.raises(RuntimeError, match="migrate-main-cache"):
        await validate_main_cache_schema(FakeCache(MissingTablesDB()))


@pytest.mark.asyncio
async def test_cache_initialize_validates_without_running_ddl(monkeypatch):
    cache = EvaluationCache(db_path=Path("/tmp/ignored"))
    calls: list[object] = []

    async def fake_validate(value):
        calls.append(value)

    monkeypatch.setattr(
        "wd_notability.schema_migrations.validate_main_cache_schema",
        fake_validate,
    )

    await cache.initialize()
    await cache.initialize()

    assert calls == [cache]


@pytest.mark.asyncio
async def test_descending_cursor_write_is_atomic_and_rejects_regression_sql():
    class CursorDB:
        def __init__(self):
            self.calls: list[tuple[str, object]] = []

        async def execute(self, sql: str, params=None):
            self.calls.append((" ".join(sql.split()), params))
            return FakeCursor()

        async def commit(self):
            return None

    class CursorCache(FakeCache):
        async def initialize(self):
            return None

        def _write_guard(self):
            return _AsyncNullContext()

    class _AsyncNullContext:
        async def __aenter__(self):
            return None

        async def __aexit__(self, exc_type, exc, tb):
            return False

    db = CursorDB()
    await cache_state.set_descending_cursor_state(CursorCache(db), "cursor", 50)

    write_sql, params = db.calls[1]
    assert "ON DUPLICATE KEY UPDATE" in write_sql
    assert "JSON_EXTRACT" in write_sql
    assert "<=" in write_sql
    assert params == ("cursor", '{"cursor_id": 50}')


@pytest.mark.asyncio
async def test_initial_lookup_state_write_does_not_replace_existing_value():
    class CursorDB:
        def __init__(self):
            self.calls: list[tuple[str, object]] = []

        async def execute(self, sql: str, params=None):
            self.calls.append((" ".join(sql.split()), params))
            return FakeCursor()

        async def commit(self):
            return None

    class CursorCache(FakeCache):
        async def initialize(self):
            return None

        def _write_guard(self):
            return _AsyncNullContext()

    class _AsyncNullContext:
        async def __aenter__(self):
            return None

        async def __aexit__(self, exc_type, exc, tb):
            return False

    db = CursorDB()
    await cache_state.set_lookup_state_if_missing(CursorCache(db), "cursor", "initial")

    write_sql, params = db.calls[1]
    assert "ON DUPLICATE KEY UPDATE `key` = VALUES(`key`)" in write_sql
    assert "value = VALUES(value)" not in write_sql
    assert params == ("cursor", "initial")
