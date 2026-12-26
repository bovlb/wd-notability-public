from __future__ import annotations

from datetime import UTC, datetime

import pytest

from wd_notability.inlinks.cache import (
    upsert_inlinks_strong_many,
    upsert_inlinks_strong_rows,
)
from wd_notability.models import NotabilityLevel


@pytest.mark.asyncio
async def test_upsert_inlinks_strong_many_sets_timestamp_and_dedupes():
    captured_items = []

    class FakeCache:
        async def initialize(self):
            return None

        @staticmethod
        def _normalize_qid(qid):
            return qid

        async def upsert_inlinks_many(self, items):
            captured_items.extend(items)
            return [(item.qid, item.inlinks_last_evaluated) for item in items]

    cache = FakeCache()

    changed = await upsert_inlinks_strong_many(
        cache,
        ["Q2", "Q1", "Q2"],
        inlinks_last_evaluated=123456,
    )

    assert [qid for qid, _ in changed] == ["Q2", "Q1"]
    assert all(summary == 123456 for _, summary in changed)
    assert [item.qid for item in captured_items] == ["Q2", "Q1"]
    assert all(item.n3_inlinks == NotabilityLevel.STRONG for item in captured_items)
    assert all(item.inlinks_count is None for item in captured_items)
    assert all(item.inlinks_last_evaluated == 123456 for item in captured_items)


@pytest.mark.asyncio
async def test_upsert_inlinks_strong_many_can_skip_missing_rows():
    calls = []

    class FakeCache:
        async def initialize(self):
            return None

        @staticmethod
        def _normalize_qid(qid):
            return qid

        async def get_many(self, qids):
            calls.append(list(qids))
            return {}

        async def upsert_inlinks_many(self, items):
            raise AssertionError("should not write missing rows")

    changed = await upsert_inlinks_strong_many(
        FakeCache(),
        ["Q2", "Q1"],
        inlinks_last_evaluated=123456,
        create_missing=False,
    )

    assert changed == []
    assert calls == [["Q2", "Q1"]]


@pytest.mark.asyncio
async def test_upsert_inlinks_strong_rows_notifies_after_write_without_explicit_transaction():
    executed_sql: list[str] = []
    executed_params: list[list[object]] = []
    published: list[tuple[str, list[str]]] = []
    connection_closed = False

    class FakeCursor:
        async def fetchall(self):
            return [(1, 5)]

    class FakeDb:
        async def execute(self, sql, params):
            executed_sql.append(sql)
            executed_params.append(list(params))
            return FakeCursor()

    class FakeConnect:
        async def __aenter__(self):
            return FakeDb()

        async def __aexit__(self, exc_type, exc, tb):
            nonlocal connection_closed
            connection_closed = True
            return False

    class FakeCache:
        _backend_name = "mariadb"

        async def initialize(self):
            return None

        @staticmethod
        def _normalize_qid(qid):
            return qid

        @staticmethod
        def _parse_qid(qid):
            return int(str(qid)[1:])

        @staticmethod
        def _chunked(values):
            yield list(values)

        async def get_many(self, qids):
            return {qid: object() for qid in qids if qid == "Q1"}

        def _connect(self):
            return FakeConnect()

        async def publish_cache_changes(self, kind, qids):
            assert connection_closed
            published.append((kind, qids))

    changed = await upsert_inlinks_strong_rows(
        FakeCache(),
        [("Q1", 123), ("Q2", 456)],
        create_missing=False,
    )

    assert changed == [("Q1", 5)]
    assert executed_sql
    assert all("BEGIN IMMEDIATE" not in sql for sql in executed_sql)
    assert executed_params == [[1, None, 5, datetime.fromtimestamp(123, tz=UTC)]]
    assert published == [("inlinks", ["Q1"])]
