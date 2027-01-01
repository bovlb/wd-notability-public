from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from wd_notability.inlinks import db_read, db_write


class _FakeCursor:
    def __init__(self, rows: list[tuple[object, ...]] | None = None, rowcount: int = 0):
        self._rows = rows or []
        self._offset = 0
        self.rowcount = rowcount
        self.fetchmany_calls: list[int] = []

    async def fetchall(self):
        return list(self._rows)

    async def fetchmany(self, size: int | None = None):
        size = 1 if size is None else max(1, int(size))
        self.fetchmany_calls.append(size)
        start = self._offset
        end = min(len(self._rows), start + size)
        self._offset = end
        return list(self._rows[start:end])

    async def fetchone(self):
        return self._rows[0] if self._rows else None


class _FakeDB:
    def __init__(self, *, rows: list[tuple[object, ...]] | None = None, rowcount: int = 0):
        self.rows = rows or []
        self.rowcount = rowcount
        self.executed: list[tuple[str, tuple[object, ...] | list[object]]] = []
        self.last_cursor: _FakeCursor | None = None

    async def execute(self, sql: str, params=None):
        self.executed.append((sql, tuple(params or ())))
        self.last_cursor = _FakeCursor(self.rows, self.rowcount)
        return self.last_cursor

    async def executemany(self, sql: str, rows):
        self.executed.append((sql, [tuple(row) for row in rows]))
        return _FakeCursor(rowcount=self.rowcount)


class _FakeCache:
    def __init__(self, db: _FakeDB):
        self._db = db
        self._backend_name = "mariadb"
        self.initialized = 0
        self.warned: list[tuple[str, int, dict[str, object]]] = []

    async def initialize(self):
        self.initialized += 1

    def _as_uint32(self, value, _name):
        return int(value)

    def _parse_qid(self, qid):
        if isinstance(qid, int):
            return qid
        if isinstance(qid, str) and qid.startswith("Q") and qid[1:].isdigit():
            return int(qid[1:])
        raise ValueError("bad qid")

    @asynccontextmanager
    async def _connect(self):
        yield self._db

    @asynccontextmanager
    async def _write_guard(self):
        yield None

    def _normalize_owner_id(self, owner_id: str) -> str:
        return owner_id.strip()

    def _warn_slow_write(self, label: str, _started: float, **kwargs):
        self.warned.append((label, 0, kwargs))


@pytest.mark.asyncio
async def test_inlinks_write_upsert_interest_rows_deduplicates_qids():
    db = _FakeDB()
    cache = _FakeCache(db)

    written = await db_write.upsert_pubsub_interest_rows(
        cache,
        worker_id="worker-a",
        qids=[1, 2, 2, 3],
        priority=7,
        wants_content=True,
        wants_inlinks=True,
    )

    assert written == 3
    sql, rows = db.executed[0]
    assert "INSERT INTO interest" in sql
    assert rows == [
        ("worker-a", 1, 7, 1, 1),
        ("worker-a", 2, 7, 1, 1),
        ("worker-a", 3, 7, 1, 1),
    ]


@pytest.mark.asyncio
async def test_inlinks_write_delete_interest_rows_uses_qid_list():
    db = _FakeDB(rowcount=2)
    cache = _FakeCache(db)

    deleted = await db_write.delete_pubsub_interest_rows(
        cache,
        worker_id="worker-a",
        qids=[3, 3, 4],
    )

    assert deleted == 2
    sql, params = db.executed[0]
    assert "DELETE FROM interest" in sql
    assert params == ("worker-a", 3, 4)


@pytest.mark.asyncio
async def test_inlinks_read_list_targets_converts_rows_and_limit():
    timestamp = datetime(2026, 7, 25, 12, 0, tzinfo=UTC)
    db = _FakeDB(rows=[(42, 11, 5, 2, timestamp)])
    cache = _FakeCache(db)

    rows = await db_read.list_pubsub_inlinks_targets_with_state(cache, limit=5)

    assert rows == [("Q42", 11, 5, 2, int(timestamp.timestamp()))]
    sql, params = db.executed[0]
    assert "LIMIT ?" in sql
    assert params == (5,)


@pytest.mark.asyncio
async def test_inlinks_read_list_targets_streams_rows_in_batches(monkeypatch):
    timestamp = datetime(2026, 7, 25, 12, 0, tzinfo=UTC)
    db = _FakeDB(rows=[(41, 9, 4, 1, timestamp), (42, 11, 5, 2, timestamp)])
    cache = _FakeCache(db)

    monkeypatch.setattr(db_read, "INLINKS_INTEREST_READ_BATCH_SIZE", 1)

    rows = await db_read.list_pubsub_inlinks_targets_with_state(cache, limit=5)

    assert rows == [
        ("Q41", 9, 4, 1, int(timestamp.timestamp())),
        ("Q42", 11, 5, 2, int(timestamp.timestamp())),
    ]
    assert db.last_cursor is not None
    assert db.last_cursor.fetchmany_calls[:3] == [1, 1, 1]


@pytest.mark.asyncio
async def test_inlinks_read_list_targets_preserves_missing_count():
    timestamp = datetime(2026, 7, 25, 12, 0, tzinfo=UTC)
    db = _FakeDB(rows=[(42, 11, None, 2, timestamp)])
    cache = _FakeCache(db)

    rows = await db_read.list_pubsub_inlinks_targets_with_state(cache, limit=5)

    assert rows == [("Q42", 11, None, 2, int(timestamp.timestamp()))]


@pytest.mark.asyncio
async def test_inlinks_read_has_interest_uses_query_filter():
    db = _FakeDB(rows=[(1,)])
    cache = _FakeCache(db)

    assert await db_read.has_pubsub_inlinks_interest(cache, "Q42") is True
    sql, params = db.executed[0]
    assert "wants_inlinks = 1" in sql
    assert params == (42,)


@pytest.mark.asyncio
async def test_inlinks_waits_for_content_before_applying_limit():
    import sqlite3

    # Q1 (universe), Q2 (Earth), Q3 (life) and Q42 (Douglas Adams) stand in
    # for missing content, a placeholder, a deletion and a completed evaluation.
    db = sqlite3.connect(":memory:")
    try:
        db.executescript("""
            CREATE TABLE interest(qid, worker_id, priority, wants_inlinks);
            CREATE TABLE content_evaluation(qid INTEGER PRIMARY KEY, content_last_revid, deleted);
            CREATE TABLE inlinks_cache(qid INTEGER PRIMARY KEY, inlinks_count, n3_inlinks, inlinks_last_evaluated);
            INSERT INTO interest VALUES (1,'web',40,1), (2,'web',30,1), (3,'web',20,1), (42,'web',10,1);
            INSERT INTO content_evaluation VALUES (2,NULL,0), (3,30,1), (42,42,0);
        """)

        async def execute(sql, params):
            return _FakeCursor(db.execute(sql, params).fetchall())

        cache = _FakeCache(SimpleNamespace(execute=execute))
        assert await db_read.has_pubsub_inlinks_interest(cache, "Q1")
        assert await db_read.list_pubsub_inlinks_targets(cache, limit=1) == ["Q42"]
        assert await db_read.count_pubsub_inlinks_targets(cache) == 1
        assert [row[0] for row in await db_read.list_inlinks_work_candidates(cache)] == ["Q42"]
        assert (await db_read.count_inlinks_work_candidates(cache))["unknown_active"] == 1

        db.execute("INSERT INTO content_evaluation VALUES (1,10,0)")
        db.execute("UPDATE content_evaluation SET content_last_revid=20 WHERE qid=2")
        assert await db_read.list_pubsub_inlinks_targets(cache) == ["Q1", "Q2", "Q42"]
        assert await db_read.count_pubsub_inlinks_targets(cache) == 3
    finally:
        db.close()
