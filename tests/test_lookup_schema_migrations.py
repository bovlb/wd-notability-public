from __future__ import annotations

import pytest

from wd_notability.lookup_builder_lock import (
    acquire_lookup_builder_lock,
    release_lookup_builder_lock,
)
from wd_notability.lookup_schema_migrations import (
    LOOKUP_TABLES_MIGRATION,
    REQUIRED_LOOKUP_TABLES,
    apply_lookup_schema_migrations,
    validate_lookup_schema,
)


class _MigrationCursor:
    def __init__(self, *, migration_applied: bool = False):
        self.migration_applied = migration_applied
        self.executed: list[tuple[str, object | None]] = []
        self._row = None

    def execute(self, sql, params=None):
        normalized = " ".join(str(sql).split())
        self.executed.append((normalized, params))
        if normalized.startswith("SELECT GET_LOCK"):
            self._row = (1,)
        elif normalized.startswith("SELECT RELEASE_LOCK"):
            self._row = (1,)
        elif normalized.startswith("SELECT 1 FROM schema_migrations"):
            self._row = (1,) if self.migration_applied else None
        elif normalized.startswith("INSERT INTO schema_migrations"):
            self.migration_applied = True
            self._row = None
        elif normalized.startswith("SHOW TABLES LIKE"):
            self._row = (params[0],)
        elif normalized.startswith("SHOW COLUMNS FROM osm_usage_v2 LIKE 'tag'"):
            self._row = ("tag", "varchar(255)")
        elif normalized.startswith("SHOW COLUMNS FROM osm_usage_v2 LIKE 'count'"):
            self._row = ("count", "bigint")
        elif normalized.startswith("SHOW COLUMNS FROM"):
            self._row = ("qid", "bigint unsigned")
        elif normalized.startswith("SELECT COUNT(*)"):
            self._row = (0,)
        else:
            self._row = None

    def fetchone(self):
        return self._row


class _MigrationDB:
    def __init__(self, cursor):
        self.cursor_obj = cursor
        self.commit_calls = 0

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.commit_calls += 1

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class _MigrationBackend:
    def __init__(self, cursor):
        self.db = _MigrationDB(cursor)

    def _connect(self):
        return self.db


def test_apply_lookup_schema_migration_is_locked_and_versioned():
    cursor = _MigrationCursor()
    backend = _MigrationBackend(cursor)

    applied = apply_lookup_schema_migrations(backend)

    assert applied == [LOOKUP_TABLES_MIGRATION]
    assert backend.db.commit_calls == 1
    statements = [sql for sql, _params in cursor.executed]
    assert statements[0].startswith("SELECT GET_LOCK")
    assert any("CREATE TABLE IF NOT EXISTS namespace_prefixes" in sql for sql in statements)
    assert any("CREATE TABLE IF NOT EXISTS osm_usage_staging" in sql for sql in statements)
    assert any("INSERT INTO schema_migrations" in sql for sql in statements)
    assert any(sql.startswith("SELECT RELEASE_LOCK") for sql in statements)


def test_lookup_schema_validation_is_read_only():
    cursor = _MigrationCursor(migration_applied=True)
    backend = _MigrationBackend(cursor)

    validate_lookup_schema(backend)

    statements = [sql for sql, _params in cursor.executed]
    assert all(sql.startswith("SHOW TABLES") or sql.startswith("SELECT 1") for sql in statements)
    assert len([sql for sql in statements if sql.startswith("SHOW TABLES")]) == (
        len(REQUIRED_LOOKUP_TABLES) + 1
    )


def test_lookup_schema_validation_requires_explicit_migration():
    cursor = _MigrationCursor(migration_applied=False)
    backend = _MigrationBackend(cursor)

    with pytest.raises(RuntimeError, match="migrate-lookup-cache"):
        validate_lookup_schema(backend)


def test_lookup_builder_lock_uses_database_advisory_lock():
    cursor = _MigrationCursor()

    acquire_lookup_builder_lock(cursor, "osm")
    release_lookup_builder_lock(cursor, "osm")

    assert cursor.executed == [
        (
            "SELECT GET_LOCK(%s, %s)",
            ("wd_notability_lookup_builder_osm", 30),
        ),
        (
            "SELECT RELEASE_LOCK(%s)",
            ("wd_notability_lookup_builder_osm",),
        ),
    ]
