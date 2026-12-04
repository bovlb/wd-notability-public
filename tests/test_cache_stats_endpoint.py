from __future__ import annotations

import pytest

from server import app as app_module
from server import routes_api
from wd_notability.content import db_read


@pytest.mark.asyncio
async def test_cache_stats_endpoint_caches_main_cache_summary(monkeypatch):
    routes_api._CACHE_DIAGNOSTIC_VALUES.clear()
    calls = 0

    class FakeEvaluationCache:
        async def stats(self):
            nonlocal calls
            calls += 1
            return {"evaluations": {"entries": 1}}

    monkeypatch.setattr(app_module, "CACHE", FakeEvaluationCache())

    stats = await routes_api.api_cache_stats()
    cached_stats = await routes_api.api_cache_stats()

    assert stats["evaluations"]["entries"] == 1
    assert "lookup_cache" not in stats
    assert cached_stats == stats
    assert calls == 1


@pytest.mark.asyncio
async def test_cache_breakdown_uses_fetchone_aggregates_only():
    sql_calls: list[str] = []
    fetchall_called = False

    class FakeCursor:
        def __init__(self, row):
            self.row = row

        async def fetchone(self):
            return self.row

        async def fetchall(self):
            nonlocal fetchall_called
            fetchall_called = True
            return []

    class FakeDB:
        async def execute(self, sql, params=None):
            sql_calls.append(sql)
            if "FROM content_evaluation" in sql:
                return FakeCursor((10, 9, 2, 5, 6, 1))
            if "FROM inlinks_cache" in sql:
                return FakeCursor((8, 7, 6))
            raise AssertionError(sql)

    class FakeConnect:
        async def __aenter__(self):
            return FakeDB()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class FakeCache:
        async def initialize(self):
            return None

        def _connect(self):
            return FakeConnect()

    summary = await db_read.breakdown(FakeCache())

    assert summary == {
        "tables": {
            "content_evaluation": {
                "total": 10,
                "evaluated": 9,
                "redirects": 2,
                "with_sitelinks": 5,
                "with_claims": 6,
                "deleted": 1,
            },
            "inlinks_cache": {
                "total": 8,
                "evaluated": 7,
                "with_inlinks": 6,
            },
        },
    }
    assert fetchall_called is False
    assert len(sql_calls) == 2
    assert all(sql.count("FROM ") == 1 for sql in sql_calls)
    assert not any(" JOIN " in sql.upper() for sql in sql_calls)


@pytest.mark.asyncio
async def test_cache_stats_uses_two_aggregate_queries_only():
    sql_calls: list[str] = []

    class FakeCursor:
        def __init__(self, row):
            self.row = row

        async def fetchone(self):
            return self.row

        async def fetchall(self):
            raise AssertionError("stats must not materialize cache rows")

    class FakeDB:
        async def execute(self, sql, params=None):
            sql_calls.append(sql)
            if "FROM content_evaluation" in sql:
                return FakeCursor((10, 100, 200))
            if "FROM recent_modification" in sql:
                return FakeCursor((90, 210))
            raise AssertionError(sql)

    class FakeConnect:
        async def __aenter__(self):
            return FakeDB()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class FakeCache:
        database = "test"

        async def initialize(self):
            return None

        def _connect(self):
            return FakeConnect()

    summary = await db_read.stats(FakeCache())

    assert summary["evaluations"] == {
        "entries": 10,
        "oldest_content_last_revid": 100,
        "newest_content_last_revid": 200,
        "oldest_recent_changes_last_revid": 90,
        "newest_recent_changes_last_revid": 210,
    }
    assert len(sql_calls) == 2
    assert all(sql.count("FROM ") == 1 for sql in sql_calls)
