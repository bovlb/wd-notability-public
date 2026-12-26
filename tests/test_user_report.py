import json
import sqlite3
from collections import Counter
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

import server.app as app
from server import routes_api
from server.render_helpers import _creation_overall
from wd_notability import creation_cache, creation_history
from wd_notability.content import db_read
from wd_notability.evaluation_cache import EvaluationCache
from wd_notability.models import NotabilityLevel as Level


@pytest.mark.asyncio
async def test_user_report_batches_and_uses_dashboard_classes(monkeypatch):
    # Q1 (universe), Q2 (Earth) and Q3 (life) stand in for cached creations.
    lookup = AsyncMock(return_value={"Test User": 7})
    monkeypatch.setattr(routes_api, "web_lookup_creator_actor_ids", lookup)
    monkeypatch.setattr(routes_api, "USER_REPORT_BATCH", 2)
    rows = [("Q1", "empty", 100, False), ("Q2", "none", None, True), ("Q3", "unknown", None, True)]
    cache = SimpleNamespace(list_creator_report_rows=AsyncMock(side_effect=[rows, rows[2:]]))
    monkeypatch.setattr(app, "CACHE", cache)
    first = await routes_api.api_user_report("test_User")
    assert first["user"] == "Test User"
    lookup.assert_awaited_once_with(["Test User"])
    cache.list_creator_report_rows.assert_awaited_once_with(7, after=0, limit=3, start=None, end=None)
    assert [item["overall"] for item in first["items"]] == ["empty", "none"]
    assert first["next"] == 2
    last = await routes_api.api_user_report("Test User", first["next"])
    cache.list_creator_report_rows.assert_awaited_with(7, after=2, limit=3, start=None, end=None)
    assert last["next"] is None
    assert last["items"] == [{"qid": "Q3", "overall": "unknown", "created": None, "stale": True}]


@pytest.mark.asyncio
async def test_user_report_never_falls_back_to_all_creators(monkeypatch):
    monkeypatch.setattr(routes_api, "web_lookup_creator_actor_ids", AsyncMock(return_value={}))
    cache = SimpleNamespace(list_creator_report_rows=AsyncMock())
    monkeypatch.setattr(app, "CACHE", cache)
    for user, status in [("  ", 400), ("Missing", 404)]:
        with pytest.raises(HTTPException) as exc:
            await routes_api.api_user_report(user)
        assert exc.value.status_code == status
    cache.list_creator_report_rows.assert_not_awaited()


@pytest.mark.asyncio
async def test_user_report_date_bounds(monkeypatch):
    lookup = AsyncMock(return_value={"Test": 7})
    monkeypatch.setattr(routes_api, "web_lookup_creator_actor_ids", lookup)
    cache = SimpleNamespace(list_creator_report_rows=AsyncMock(return_value=[]))
    monkeypatch.setattr(app, "CACHE", cache)
    await routes_api.api_user_report("Test", after=10, start="2026-01-01T01:00:00+01:00", end="2026-01-02")
    cache.list_creator_report_rows.assert_awaited_once_with(
        7, after=10, limit=501, start=datetime(2026, 1, 1, tzinfo=UTC), end=datetime(2026, 1, 2, tzinfo=UTC),
    )
    for start in ("invalid", "2026-01-02", "2026-01-03"):
        with pytest.raises(HTTPException) as exc:
            await routes_api.api_user_report("Test", start=start, end="2026-01-02")
        assert exc.value.status_code == 422
    lookup.assert_awaited_once()


@pytest.mark.asyncio
async def test_compact_report_six_requests_for_large_creator(monkeypatch):
    monkeypatch.setattr(routes_api, "web_lookup_creator_actor_ids", AsyncMock(return_value={"Test": 7}))

    async def read(actor_id, *, after, limit, start, end):
        return [(f"Q{i}", "none" if i <= 547 else "strong", 123, False)
                for i in range(after + 1, min(53000, after + limit) + 1)]

    cache = SimpleNamespace(list_creator_report_rows=AsyncMock(side_effect=read))
    monkeypatch.setattr(app, "CACHE", cache)
    after = 0
    rows = []
    while after is not None:
        response = await routes_api.api_user_report("Test", after=after, compact=True)
        data = json.loads(response.body)
        rows.extend(data["rows"])
        after = data["next"]
    assert cache.list_creator_report_rows.await_count == 6
    assert [row[0] for row in rows] == [f"Q{i}" for i in range(1, 53001)]
    assert sum(row[1] == "none" for row in rows) == 547


class ReportFixture:
    """Run both projections over identical local test records."""
    def __init__(self):
        self.db = sqlite3.connect(":memory:")
        self.db.executescript("""
            CREATE TABLE creation_metadata(qid INTEGER PRIMARY KEY, creator_actor_id, creation_time);
            CREATE INDEX creator ON creation_metadata(creator_actor_id);
            CREATE TABLE actors(actor_id INTEGER PRIMARY KEY, actor_name);
            CREATE TABLE content_evaluation(qid INTEGER PRIMARY KEY, content_last_revid, redirect_target,
                has_sitelinks_count, has_claims_count, deleted, n1, n2a, n2b, last_updated);
            CREATE TABLE recent_modification(qid INTEGER PRIMARY KEY, recent_changes_last_revid);
            CREATE TABLE inlinks_cache(qid INTEGER PRIMARY KEY, inlinks_count, n3_inlinks);
            CREATE TABLE osm_usage_v2(qid, tag, count, PRIMARY KEY(qid, tag));
            CREATE TABLE sdc_usage(qid INTEGER PRIMARY KEY, usage_count);
            CREATE TABLE wiki_subscribers(qid INTEGER PRIMARY KEY);
            CREATE TABLE content_deletion_events(qid INTEGER, event_timestamp);
            CREATE INDEX deletion ON content_deletion_events(qid);
        """)

    async def initialize(self):
        pass

    @asynccontextmanager
    async def _connect(self):
        yield self

    async def execute(self, sql, args):
        params = [arg.isoformat(" ") if isinstance(arg, datetime) else arg for arg in args]
        return SimpleNamespace(fetchall=AsyncMock(return_value=self.db.execute(sql, params).fetchall()))

    _parse_qid = staticmethod(lambda qid: int(qid[1:]))
    _normalize_qid = staticmethod(str)
    _redirect_target_join_clause = staticmethod(EvaluationCache._redirect_target_join_clause)
    _redirect_target_stale_expr = staticmethod(EvaluationCache._redirect_target_stale_expr)
    _content_policy_join_clause = staticmethod(lambda: "")
    _content_policy_stale_expr = staticmethod(lambda: "0")


@pytest.mark.asyncio
async def test_creator_projection_matches_subscription_snapshots():
    cache = ReportFixture()
    db = cache.db
    try:
        # Synthetic rows cover every class, missing evaluations and stale content.
        db.executemany("INSERT INTO creation_metadata VALUES (?, 7, ?)", [(i, i) for i in range(1, 17)])
        db.execute("INSERT INTO creation_metadata VALUES (17, 8, NULL)")
        db.executemany("INSERT INTO content_evaluation VALUES (?, 1, NULL, 0, 1, 0, 0, 0, 0, 10)",
                       [(i,) for i in range(1, 15)])
        db.executemany("INSERT INTO inlinks_cache VALUES (?, 0, 0)", [(i,) for i in range(1, 14)])
        db.execute("UPDATE content_evaluation SET deleted=1 WHERE qid=1")
        db.execute("UPDATE content_evaluation SET redirect_target=3 WHERE qid=2")
        db.execute("UPDATE content_evaluation SET has_claims_count=0 WHERE qid IN (3, 4)")
        db.execute("UPDATE content_evaluation SET n1=? WHERE qid=4", (Level.STRONG,))
        db.execute("UPDATE content_evaluation SET n2a=? WHERE qid=5", (Level.WEAK,))
        db.execute("UPDATE content_evaluation SET n2b=? WHERE qid=6", (Level.STRONG,))
        db.execute("INSERT INTO osm_usage_v2 VALUES (7, 'a', 1), (7, 'b', 2)")
        db.execute("INSERT INTO wiki_subscribers VALUES (8)")
        db.execute("INSERT INTO sdc_usage VALUES (9, 1), (16, 1)")
        db.execute("INSERT INTO recent_modification VALUES (10, 2)")
        db.execute("INSERT INTO content_deletion_events VALUES (11, 9), (11, 11)")
        db.execute("UPDATE inlinks_cache SET n3_inlinks=? WHERE qid=12", (Level.STRONG,))
        db.execute("UPDATE content_evaluation SET content_last_revid=NULL WHERE qid=13")
        db.execute("INSERT INTO inlinks_cache VALUES (15, 1, ?)", (Level.STRONG,))
        qids = [f"Q{i}" for i in range(1, 17)]
        snapshots = await db_read.get_subscription_snapshots(cache, qids)
        expected = [
            (qid, _creation_overall(s.evaluation) if s.evaluation else "unknown", s.creation_time, s.content_stale)
            for qid, s in snapshots.items()
        ]
        assert len(set(row[1] for row in expected)) == 9
        assert await creation_cache.list_creator_report_rows(cache, 7, after=0, limit=20) == expected
        assert await creation_cache.list_creator_report_rows(cache, 7, after=3, limit=2) == expected[3:5]

        db.execute("UPDATE creation_metadata SET creation_time='2024-12-31 23:59:59' WHERE qid <= 8")
        db.execute("UPDATE creation_metadata SET creation_time='2025-02-01 00:00:00' WHERE qid BETWEEN 9 AND 16")
        for start, subset in [(datetime(2024, 12, 1), expected[:8]),
                              (datetime(2025, 1, 1), []),
                              (datetime(2025, 2, 1), expected[8:])]:
            counts = await creation_cache.creation_month_counts(
                cache, start, creation_history.next_month(start), batch_size=3,
            )
            assert counts == Counter(row[1] for row in subset)
    finally:
        db.close()


@pytest.mark.asyncio
async def test_history_reads_only_saved_months(monkeypatch):
    cache = ReportFixture()
    monkeypatch.setattr(app, "CACHE", cache)
    cache.db.execute("CREATE TABLE lookup_state(`key` TEXT PRIMARY KEY, value TEXT)")
    key = creation_history.KEY
    with pytest.raises(HTTPException) as exc:
        await routes_api.api_creation_history()
    assert exc.value.status_code == 503
    old = {"finished": "2026-01-01T00:00:00+00:00", "undated": 3,
           "months": {"2024-12": {"none": 7}, "2025-01": {"empty": 2}}}
    cache.db.execute("INSERT INTO lookup_state VALUES (?, ?)", (key, json.dumps(old)))
    snapshot = await routes_api.api_creation_history()
    assert snapshot["months"] == old["months"]
    row = {"finished": "2026-01-02T00:00:00+00:00", "undated": 2,
           "counts": {"strong": 7}, "first": "2024-12"}
    cache.db.execute("INSERT INTO lookup_state VALUES (?, ?)", (key + ":2024-12", json.dumps(row)))
    snapshot = await routes_api.api_creation_history()
    assert snapshot["months"] == {"2024-12": {"strong": 7}, "2025-01": {"empty": 2}}
    assert snapshot["refreshed"]["2024-12"] == row["finished"]
    assert snapshot["undated"] == 2
    cache.db.close()


def test_history_missing_then_oldest_month_across_years():
    first = datetime(2024, 12, 29)
    now = datetime(2025, 2, 10)
    saved = {"2024-12": "2025-02-03", "2025-01": "2025-02-01"}
    assert creation_history.select_month(first, now, saved) == datetime(2025, 2, 1)
    saved["2025-02"] = "2025-02-04"
    assert creation_history.select_month(first, now, saved) == datetime(2025, 1, 1)


@pytest.mark.asyncio
async def test_history_worker_publishes_only_complete_months_and_sleeps(monkeypatch):
    import asyncio

    cache = ReportFixture()
    cache.db.execute("CREATE TABLE lookup_state(`key` TEXT PRIMARY KEY, value TEXT)")
    cache.db.execute("INSERT INTO creation_metadata VALUES (1, 7, '2024-12-31 23:59:59')")
    cache.db.execute("INSERT INTO creation_metadata VALUES (2, 7, NULL)")
    write = AsyncMock()
    monkeypatch.setattr(creation_history.cache_state, "set_lookup_state", write)
    await creation_history.run(cache, continuous=False, delay=60)
    _, key, value = write.await_args.args
    assert key == creation_history.KEY + ":2024-12"
    assert json.loads(value)["counts"] == {"unknown": 1}
    assert json.loads(value)["undated"] == 1
    sleep = AsyncMock(side_effect=[None, asyncio.CancelledError])
    monkeypatch.setattr(creation_history.asyncio, "sleep", sleep)
    count = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(creation_cache, "creation_month_counts", count)
    with pytest.raises(asyncio.CancelledError):
        await creation_history.run(cache, continuous=True, delay=60)
    assert write.await_count == 1
    assert [call.args[1] for call in count.await_args_list] == [datetime(2024, 12, 1), datetime(2025, 1, 1)]
    assert [call.args for call in sleep.await_args_list] == [(60,), (60,)]
    cache.db.close()
