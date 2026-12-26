import asyncio
from datetime import UTC, datetime
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

from wd_notability import evaluation_cache as evaluation_cache_module
from wd_notability import creation_cache
from wd_notability import cache_state
from wd_notability.evaluation_cache import EvaluationCache
from wd_notability.lookup_cache import lookup_cache as shared_lookup_cache
from wd_notability.models import EvaluationResult, NotabilityCriterion, NotabilityLevel


def _content_item(
    qid: str,
    *,
    n1: NotabilityLevel = NotabilityLevel.NONE,
    n2a: NotabilityLevel = NotabilityLevel.NONE,
    n2b: NotabilityLevel = NotabilityLevel.NONE,
    content_last_revid: int | None = None,
    redirect_target: int | None = None,
    has_sitelinks_count: int = 0,
    has_claims_count: int = 0,
    deleted: bool = False,
    recent_changes_last_revid: int | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        qid=qid,
        n1=n1,
        n2a=n2a,
        n2b=n2b,
        content_last_revid=content_last_revid,
        redirect_target=redirect_target,
        has_sitelinks_count=has_sitelinks_count,
        has_claims_count=has_claims_count,
        is_deleted=deleted,
        recent_changes_last_revid=recent_changes_last_revid,
    )


async def _upsert_content(cache: EvaluationCache, **kwargs) -> None:
    last_updated = kwargs.pop("last_updated", None)
    original_timestamp_sql = None
    if last_updated is not None:
        original_timestamp_sql = cache._summary_update_timestamp_sql
        cache._summary_update_timestamp_sql = lambda: str(last_updated)
    try:
        await cache.upsert_content_many([_content_item(**kwargs)])
    finally:
        if original_timestamp_sql is not None:
            cache._summary_update_timestamp_sql = original_timestamp_sql


async def _create_interest_session(
    cache: EvaluationCache,
    *,
    owner_id: str = "gadget",
    session_id: str = "sub",
    qids: list[str | int],
    priority: int = 10,
    wants_content: bool = False,
    wants_inlinks: bool = False,
):
    manager = await cache.interest.create_interest_manager(
        worker_id=f"{owner_id}:{session_id}",
        priority=priority,
        wants_content=wants_content,
        wants_inlinks=wants_inlinks,
    )
    session = manager.create_session()
    await session.replace(qids)
    return manager


async def _pick_unused_qids(cache: EvaluationCache, count: int) -> list[str]:
    selected: list[str] = []
    for qid_num in range(4294967295, 4294966500, -1):
        qid = f"Q{qid_num}"
        row, _, _ = await cache.get(qid)
        if row is not None:
            continue
        selected.append(qid)
        if len(selected) == count:
            return selected
    raise AssertionError("could not find enough unused qids for the test")


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_uses_migrated_schema_and_upserts_content_rows(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)
    qid = "Q4294967000"

    await _upsert_content(
        cache,
        qid=qid,
        n1=NotabilityLevel.WEAK,
        redirect_target=99,
        content_last_revid=123,
    )
    await cache.upsert_actor_many([
        SimpleNamespace(actor_id=1, actor_name="Alice"),
        SimpleNamespace(actor_id=2, actor_name="Bob"),
    ])
    await _upsert_content(
        cache,
        qid=qid,
        n1=NotabilityLevel.STRONG,
        redirect_target=99,
        content_last_revid=456,
    )

    row, content_last_revid, recent_changes_last_revid = await cache.get(qid)

    assert row is not None
    assert row.qid == qid
    assert row.n1 == NotabilityLevel.STRONG
    assert row.is_redirect is True
    assert content_last_revid == 456
    assert row.redirect_target == 99
    assert recent_changes_last_revid is None

    async with cache._connect() as db:
        cursor = await db.execute("SHOW TABLES LIKE 'actors'")
        assert await cursor.fetchone() is not None
        cursor = await db.execute("SHOW COLUMNS FROM actors LIKE 'last_updated'")
        assert await cursor.fetchone() is not None
        cursor = await db.execute("SELECT last_updated FROM actors WHERE actor_id = 1")
        row = await cursor.fetchone()
        assert row is not None
        assert row[0] is not None

    assert await cache.lookup_actor_names([1, 2]) == {1: "Alice", 2: "Bob"}
    assert await cache.lookup_actor_ids(["Alice", "Bob"]) == {"Alice": 1, "Bob": 2}

    stats = await cache.stats()
    assert stats["evaluations"]["entries"] >= 1
    assert stats["db_path"] == cache.database


def test_cache_prefers_toolsdb_environment(monkeypatch):
    monkeypatch.setenv("WD_NOTABILITY_DB_BACKEND", "mariadb")
    monkeypatch.setenv("TOOLSDB_HOST", "127.0.0.1")
    monkeypatch.setenv("TOOLSDB_PORT", "3306")
    monkeypatch.setenv("TOOLSDB_DATABASE", "tool-wd-notability")
    monkeypatch.setenv("TOOLSDB_USER", "tool")
    monkeypatch.setenv("TOOLSDB_PASSWORD", "secret")

    cache = EvaluationCache(db_path=Path("/tmp/ignored"))

    assert cache._backend_name == "mariadb"
    assert cache.host == "127.0.0.1"
    assert cache.database == "tool-wd-notability"


def test_cache_requires_toolsdb_env_for_mariadb(monkeypatch):
    monkeypatch.setenv("WD_NOTABILITY_DB_BACKEND", "mariadb")
    for name in ("TOOLSDB_HOST", "TOOLSDB_PORT", "TOOLSDB_DATABASE", "TOOLSDB_USER", "TOOLSDB_PASSWORD"):
        monkeypatch.delenv(name, raising=False)

    with pytest.raises(RuntimeError, match="Missing required environment variable"):
        EvaluationCache(db_path=Path("/tmp/ignored"))


@pytest.mark.asyncio
async def test_cache_open_connection_uses_autocommit(monkeypatch):
    cache = EvaluationCache(db_path=Path("/tmp/ignored"))

    captured: dict[str, object] = {}

    class FakeConnection:
        pass

    def fake_connect(**kwargs):
        captured.update(kwargs)
        return FakeConnection()

    monkeypatch.setattr(
        evaluation_cache_module,
        "credentials_from_env",
        lambda *_args: SimpleNamespace(user="tool", password="secret"),
    )
    monkeypatch.setattr(
        evaluation_cache_module,
        "require_env_value",
        lambda name: {
            "TOOLSDB_PORT": "3306",
        }[name],
    )
    monkeypatch.setattr(evaluation_cache_module.pymysql, "connect", fake_connect)

    connection = await cache._open_connection()

    assert captured["autocommit"] is True
    assert captured["connect_timeout"] == min(10.0, cache.query_timeout_seconds)
    assert captured["read_timeout"] == cache.query_timeout_seconds
    assert captured["write_timeout"] == cache.query_timeout_seconds
    assert connection._processing_timeout_seconds == cache.processing_timeout_seconds


@pytest.mark.asyncio
async def test_cache_thread_work_uses_processing_deadline(monkeypatch):
    observed: dict[str, object] = {}

    async def fake_to_thread(function, *args, **kwargs):
        observed["function"] = function
        observed["args"] = args
        observed["kwargs"] = kwargs
        return "done"

    async def fake_wait_for(awaitable, *, timeout):
        observed["timeout"] = timeout
        return await awaitable

    monkeypatch.setattr(evaluation_cache_module.asyncio, "to_thread", fake_to_thread)
    monkeypatch.setattr(evaluation_cache_module.asyncio, "wait_for", fake_wait_for)

    def blocking_call(value, *, flag=False):
        return value, flag

    result = await evaluation_cache_module._run_in_thread_with_timeout(
        17.0,
        blocking_call,
        "value",
        flag=True,
    )

    assert result == "done"
    assert observed == {
        "function": blocking_call,
        "args": ("value",),
        "kwargs": {"flag": True},
        "timeout": 17.0,
    }


@pytest.mark.asyncio
async def test_cache_state_get_lookup_state_closes_cursor():
    class FakeCursor:
        def __init__(self):
            self.closed = False
            self.fetchall_calls = 0

        async def fetchall(self):
            self.fetchall_calls += 1
            return [("value",)]

        async def close(self):
            self.closed = True

    class FakeDB:
        def __init__(self):
            self.cursor = FakeCursor()

        async def execute(self, sql: str, params=None):
            assert sql == "SELECT value FROM lookup_state WHERE `key` = %s"
            assert params == ("recent_changes_worker_cursor",)
            return self.cursor

    class FakeCache:
        async def initialize(self):
            return None

        @asynccontextmanager
        async def _connect(self):
            yield db

    db = FakeDB()
    cache = FakeCache()

    value = await cache_state.get_lookup_state(cache, "recent_changes_worker_cursor")

    assert value == "value"
    assert db.cursor.fetchall_calls == 1
    assert db.cursor.closed is True


@pytest.mark.asyncio
async def test_cache_connect_opens_fresh_connection_each_time(monkeypatch):
    cache = EvaluationCache(db_path=Path("/tmp/ignored"))

    opened: list[int] = []
    closed: list[int] = []

    class FakeConnection:
        def __init__(self, index: int):
            self.index = index

        def close(self):
            closed.append(self.index)

    async def fake_open_connection():
        index = len(opened) + 1
        opened.append(index)
        return FakeConnection(index)

    monkeypatch.setattr(cache, "_open_connection", fake_open_connection)

    async with cache._connect() as first:
        assert first.index == 1
    async with cache._connect() as second:
        assert second.index == 2

    assert opened == [1, 2]
    assert closed == [1, 2]


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_rejects_invalid_qid(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)

    with pytest.raises(ValueError, match="qid must look like Q42"):
        await cache.upsert_content_many([_content_item("X42")])


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_stats(tmp_path, monkeypatch):
    cache = EvaluationCache(db_path=tmp_path)
    monkeypatch.setattr(evaluation_cache_module.time, "time", lambda: 1000)
    qid_1, qid_2, qid_3 = await _pick_unused_qids(cache, 3)

    baseline_stats = await cache.stats()
    await _upsert_content(cache, qid=qid_1, content_last_revid=100)
    await _upsert_content(cache, qid=qid_2, content_last_revid=250)
    await _upsert_content(cache, qid=qid_3, content_last_revid=275)
    stats = await cache.stats()
    assert stats["evaluations"]["entries"] == baseline_stats["evaluations"]["entries"] + 3
    assert stats["evaluations"]["oldest_content_last_revid"] is not None
    assert stats["evaluations"]["newest_content_last_revid"] is not None
    assert stats["evaluations"]["oldest_recent_changes_last_revid"] is not None or baseline_stats["evaluations"]["oldest_recent_changes_last_revid"] is None
    assert stats["evaluations"]["newest_recent_changes_last_revid"] is not None or baseline_stats["evaluations"]["newest_recent_changes_last_revid"] is None


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_breakdown_uses_one_table_summaries(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)
    qid_1, qid_2 = await _pick_unused_qids(cache, 2)

    before = await cache.breakdown()
    await _upsert_content(
        cache,
        qid=qid_1,
        n1=NotabilityLevel.WEAK,
        n2a=NotabilityLevel.STRONG,
        n2b=NotabilityLevel.WEAK,
        content_last_revid=100,
    )
    await cache.upsert_inlinks_many([
        SimpleNamespace(
            qid=qid_1,
            n3_inlinks=NotabilityLevel.NONE,
            inlinks_count=1,
            inlinks_last_evaluated=1000,
        )
    ])
    await _upsert_content(cache, qid=qid_2, content_last_revid=200)

    breakdown = await cache.breakdown()

    assert breakdown["tables"]["content_evaluation"]["total"] == before["tables"]["content_evaluation"]["total"] + 2
    assert breakdown["tables"]["content_evaluation"]["evaluated"] == before["tables"]["content_evaluation"]["evaluated"] + 2
    assert breakdown["tables"]["inlinks_cache"]["total"] == before["tables"]["inlinks_cache"]["total"] + 1
    assert breakdown["tables"]["inlinks_cache"]["with_inlinks"] == before["tables"]["inlinks_cache"]["with_inlinks"] + 1


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_breakdown_summarizes_known_content_and_redirects(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)

    qid_1, qid_2, qid_3 = await _pick_unused_qids(cache, 3)

    before = await cache.breakdown()
    await _upsert_content(cache, qid=qid_1, redirect_target=1, content_last_revid=101)
    await _upsert_content(cache, qid=qid_2, content_last_revid=202)
    await _upsert_content(cache, qid=qid_3)

    breakdown = await cache.breakdown()

    assert breakdown["tables"]["content_evaluation"]["total"] == before["tables"]["content_evaluation"]["total"] + 3
    assert breakdown["tables"]["content_evaluation"]["evaluated"] == before["tables"]["content_evaluation"]["evaluated"] + 2
    assert breakdown["tables"]["content_evaluation"]["redirects"] == before["tables"]["content_evaluation"]["redirects"] + 1


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_pubsub_content_staleness_breakdown_counts_reason_buckets(tmp_path, monkeypatch):
    cache = EvaluationCache(db_path=tmp_path)
    await cache.initialize()
    await cache.clear()
    monkeypatch.setattr(evaluation_cache_module.time, "time", lambda: 1000)

    manager = await _create_interest_session(
        cache,
        qids=["Q1", "Q2"],
        wants_content=True,
    )
    try:
        await _upsert_content(
            cache,
            qid="Q2",
            content_last_revid=10,
            recent_changes_last_revid=20,
        )
        breakdown = await cache.pubsub.count_pubsub_content_candidates_by_staleness()

        assert breakdown == {
            "total": 2,
            "never_evaluated": 1,
            "recent_changes_missing": 0,
            "recent_changes": 1,
            "redirect_target": 0,
            "deletion_events": 0,
            "content_policy": 0,
        }

        batch_breakdown = await cache.pubsub.count_pubsub_content_candidate_staleness_for_qids(["Q2"])

        assert batch_breakdown == {
            "total": 1,
            "never_evaluated": 0,
            "recent_changes_missing": 0,
            "recent_changes": 1,
            "redirect_target": 0,
            "deletion_events": 0,
            "content_policy": 0,
        }

        reasons = await cache.pubsub.list_pubsub_content_candidate_reasons(["Q2"])

        assert reasons == {
            "Q2": "recent_changes",
        }
    finally:
        await manager.close()


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_pubsub_redirect_staleness_uses_target_last_updated(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)
    await cache.initialize()
    source_qid = "Q4294967001"
    target_qid = "Q4294967000"
    manager = await _create_interest_session(
        cache,
        qids=[source_qid],
        wants_content=True,
    )
    try:
        await _upsert_content(
            cache,
            qid=source_qid,
            content_last_revid=500,
            redirect_target=int(target_qid[1:]),
            last_updated=1000,
        )
        await _upsert_content(
            cache,
            qid=target_qid,
            content_last_revid=200,
            last_updated=2000,
        )
        await cache_state.set_content_policy_updated_at(cache, 0)

        assert await cache.pubsub.count_pubsub_content_candidate_staleness_for_qids([source_qid]) == {
            "total": 1,
            "never_evaluated": 0,
            "recent_changes_missing": 0,
            "recent_changes": 0,
            "redirect_target": 1,
            "deletion_events": 0,
            "content_policy": 0,
        }
    finally:
        await manager.close()


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_get_returns_cached_entry(tmp_path, monkeypatch):
    cache = EvaluationCache(db_path=tmp_path)
    monkeypatch.setattr(evaluation_cache_module.lookup_cache, "get_osm_usage_for", lambda qids: {"Q42"})
    monkeypatch.setattr(evaluation_cache_module.lookup_cache, "get_sdc_usage_for", lambda qids: set())
    monkeypatch.setattr(evaluation_cache_module.lookup_cache, "get_wiki_subscribers_for", lambda qids: {"Q42"})

    await _upsert_content(
        cache,
        qid="Q42",
        n1=NotabilityLevel.WEAK,
        n2a=NotabilityLevel.STRONG,
        n2b=NotabilityLevel.WEAK,
        content_last_revid=777,
        recent_changes_last_revid=456,
    )
    await cache.upsert_inlinks_many([
        SimpleNamespace(
            qid="Q42",
            n3_inlinks=NotabilityLevel.STRONG,
            inlinks_count=5,
            inlinks_last_evaluated=123,
        )
    ])

    row, content_last_revid, recent_changes_last_revid = await cache.get("Q42")

    assert row is not None
    assert row.qid == "Q42"
    assert row.n1 == NotabilityLevel.WEAK
    assert row.n2a == NotabilityLevel.STRONG
    assert row.n2b == NotabilityLevel.WEAK
    assert row.n12 == NotabilityLevel.WEAK
    assert row.n3_inlinks == NotabilityLevel.STRONG
    assert row.n3_osm == NotabilityLevel.WEAK
    assert row.n3_wikisub == NotabilityLevel.WEAK
    assert content_last_revid == 777
    assert recent_changes_last_revid == 456


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_get_marks_direct_levels_unknown_without_content_revid(tmp_path, monkeypatch):
    cache = EvaluationCache(db_path=tmp_path)
    monkeypatch.setattr(evaluation_cache_module.lookup_cache, "get_osm_usage_for", lambda qids: set())
    monkeypatch.setattr(evaluation_cache_module.lookup_cache, "get_sdc_usage_for", lambda qids: set())
    monkeypatch.setattr(evaluation_cache_module.lookup_cache, "get_wiki_subscribers_for", lambda qids: set())

    await _upsert_content(
        cache,
        qid="Q43",
        n1=NotabilityLevel.NONE,
        n2a=NotabilityLevel.NONE,
        n2b=NotabilityLevel.NONE,
        content_last_revid=None,
        recent_changes_last_revid=123,
    )

    row, content_last_revid, recent_changes_last_revid = await cache.get("Q43")

    assert row is not None
    assert row.n1 == NotabilityLevel.UNKNOWN
    assert row.n2a == NotabilityLevel.UNKNOWN
    assert row.n2b == NotabilityLevel.UNKNOWN
    assert row.n == NotabilityLevel.UNKNOWN
    assert content_last_revid is None
    assert recent_changes_last_revid == 123


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_pubsub_events_for_session_reads_last_updated(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)
    await cache.initialize()
    manager = await _create_interest_session(
        cache,
        qids=["Q42", "Q99"],
        wants_content=True,
        wants_inlinks=True,
    )
    try:
        await _upsert_content(cache, qid="Q42", n1=NotabilityLevel.WEAK, content_last_revid=100)
        await asyncio.sleep(0.01)
        await _upsert_content(cache, qid="Q42", n1=NotabilityLevel.STRONG, content_last_revid=200)
        await _upsert_content(cache, qid="Q99", n1=NotabilityLevel.NONE, content_last_revid=300)

        rows = await cache.pubsub.list_pubsub_events_for_session(
            owner_id="gadget",
            session_id="sub",
            after_event_id=0,
        )

        assert [row["qid"] for row in rows] == [42, 99]
        assert [row["event_type"] for row in rows] == ["summary_change", "summary_change"]
        assert rows[0]["content_last_revid"] == 200
        assert rows[1]["content_last_revid"] == 300
        assert rows[0]["n1"] == 3
        assert rows[1]["n1"] == 0
    finally:
        await manager.close()


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_content_policy_cutoff_marks_old_content_stale(tmp_path, monkeypatch):
    cache = EvaluationCache(db_path=tmp_path)
    await cache.initialize()
    manager = await _create_interest_session(
        cache,
        qids=["Q42"],
        wants_content=True,
    )

    try:
        monkeypatch.setattr(evaluation_cache_module.time, "time", lambda: 1000)
        await _upsert_content(
            cache,
            qid="Q42",
            n1=NotabilityLevel.NONE,
            content_last_revid=500,
            recent_changes_last_revid=500,
            last_updated=1000,
        )

        await cache_state.set_content_policy_updated_at(cache, 1500)

        assert await cache_state.get_content_policy_updated_at(cache) == datetime.fromtimestamp(1500, tz=UTC)
        assert await cache.is_stale_content_qid("Q42") is True
        assert (await cache.get_content_staleness_for_qids(["Q42"]))["Q42"] is True
        assert (await cache.get_content_staleness_for_qids(["Q999999"]))["Q999999"] is True
        assert "Q42" in await cache.list_stale_content_qids()
        assert "Q42" in await cache.pubsub.list_pubsub_content_candidates()
        assert await cache.pubsub.count_pubsub_content_candidates() >= 1
    finally:
        await manager.close()


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_reset_main_cache_can_set_content_policy_cutoff_without_clearing(tmp_path, monkeypatch):
    cache = EvaluationCache(db_path=tmp_path)

    monkeypatch.setattr(evaluation_cache_module.time, "time", lambda: 1000)
    await _upsert_content(
        cache,
        qid="Q42",
        n1=NotabilityLevel.STRONG,
        content_last_revid=500,
        recent_changes_last_revid=500,
    )

    await evaluation_cache_module.reset_main_cache(
        tmp_path,
        content_policy_updated_at=1500,
    )

    fresh_cache = EvaluationCache(db_path=tmp_path)
    row, content_last_revid, recent_changes_last_revid = await fresh_cache.get("Q42")
    assert row is not None
    assert content_last_revid == 500
    assert recent_changes_last_revid == 500
    assert await cache_state.get_content_policy_updated_at(fresh_cache) == datetime.fromtimestamp(1500, tz=UTC)


@pytest.mark.asyncio
async def test_cache_clear_interest_batches_until_empty(monkeypatch):
    cache = EvaluationCache(db_path=Path("/tmp/ignored"))

    monkeypatch.setattr(cache, "initialize", lambda: asyncio.sleep(0))

    rowcounts = [5000, 123, 0]
    executed_sql: list[str] = []
    commits = 0

    class FakeCursor:
        def __init__(self, rowcount: int):
            self.rowcount = rowcount

    class FakeDB:
        async def execute(self, sql: str, params=None):
            nonlocal rowcounts
            executed_sql.append(sql)
            assert sql == "DELETE FROM interest LIMIT 5000"
            return FakeCursor(rowcounts.pop(0))

        async def commit(self):
            nonlocal commits
            commits += 1

    class FakeConnect:
        async def __aenter__(self):
            return FakeDB()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    monkeypatch.setattr(cache, "_connect", lambda: FakeConnect())

    deleted = await cache.clear_interest()

    assert deleted == 5123
    assert executed_sql == [
        "DELETE FROM interest LIMIT 5000",
        "DELETE FROM interest LIMIT 5000",
        "DELETE FROM interest LIMIT 5000",
    ]
    assert commits == 2


@pytest.mark.asyncio
async def test_reset_sources_can_clear_interest_only(monkeypatch):
    cache = EvaluationCache(db_path=Path("/tmp/ignored"))

    monkeypatch.setattr(cache, "initialize", lambda: asyncio.sleep(0))
    monkeypatch.setattr(cache, "clear_interest", lambda: asyncio.sleep(0, result=9))

    called = False

    class FakeConnect:
        async def __aenter__(self):
            nonlocal called
            called = True
            raise AssertionError("reset_sources should not open a transaction for interest only")

        async def __aexit__(self, exc_type, exc, tb):
            return False

    monkeypatch.setattr(cache, "_connect", lambda: FakeConnect())

    updated = await cache.reset_sources(["interest"])

    assert updated == 9
    assert called is False


@pytest.mark.asyncio
async def test_reset_sources_content_leaves_creation_metadata(monkeypatch):
    cache = EvaluationCache(db_path=Path("/tmp/ignored"))

    monkeypatch.setattr(cache, "initialize", lambda: asyncio.sleep(0))

    class FakeGuard:
        async def __aenter__(self):
            return None

        async def __aexit__(self, exc_type, exc, tb):
            return False

    monkeypatch.setattr(cache, "_write_guard", lambda: FakeGuard())

    executed_sql: list[str] = []

    class FakeCursor:
        def __init__(self, rowcount: int):
            self.rowcount = rowcount

    class FakeDB:
        async def execute(self, sql: str, params=None):
            executed_sql.append(sql)
            if sql == "BEGIN IMMEDIATE":
                return FakeCursor(0)
            if sql == "DELETE FROM content_evaluation":
                return FakeCursor(7)
            if sql == "DELETE FROM recent_modification":
                return FakeCursor(11)
            if sql == "DELETE FROM lookup_state WHERE `key` IN (?)":
                assert params == ("content_unknown_n12_creation_cursor",)
                return FakeCursor(1)
            raise AssertionError(f"unexpected SQL: {sql}")

        async def commit(self):
            return None

    class FakeConnect:
        async def __aenter__(self):
            return FakeDB()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    monkeypatch.setattr(cache, "_connect", lambda: FakeConnect())

    updated = await cache.reset_sources(["content"])

    assert updated == 18
    assert executed_sql == [
        "DELETE FROM content_evaluation",
        "DELETE FROM recent_modification",
        "DELETE FROM lookup_state WHERE `key` IN (?)",
    ]


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_pubsub_events_for_session_reflects_external_usage(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)
    await cache.initialize()
    manager = await _create_interest_session(
        cache,
        qids=["Q42"],
        wants_content=True,
        wants_inlinks=True,
    )
    try:
        await _upsert_content(cache, qid="Q42", n1=NotabilityLevel.NONE, content_last_revid=100)

        shared_lookup_cache.initialize()
        async with cache._connect() as db:
            await db.execute("BEGIN IMMEDIATE")
            await db.execute(
                """
                INSERT INTO osm_usage_v2 (qid, tag, count)
                VALUES (42, 'wikidata', 1)
                ON DUPLICATE KEY UPDATE
                    count = VALUES(count)
                """
            )
            await db.execute(
                """
                INSERT INTO sdc_usage (qid, usage_count)
                VALUES (42, 1)
                ON DUPLICATE KEY UPDATE usage_count = VALUES(usage_count)
                """
            )
            await db.execute(
                """
                INSERT INTO wiki_subscribers (qid)
                VALUES (42)
                ON DUPLICATE KEY UPDATE qid = VALUES(qid)
                """
            )
            await db.commit()

        rows = await cache.pubsub.list_pubsub_events_for_session(
            owner_id="gadget",
            session_id="sub",
            after_event_id=0,
        )

        assert len(rows) == 1
        assert rows[0]["qid"] == 42
        assert rows[0]["n3_osm"] == int(NotabilityLevel.WEAK)
        assert rows[0]["n3_sdc"] == int(NotabilityLevel.STRONG)
        assert rows[0]["n3_wikisub"] == int(NotabilityLevel.WEAK)
    finally:
        await manager.close()


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_pubsub_interest_items_accept_datetime_aggregates(monkeypatch, tmp_path):
    cache = EvaluationCache(db_path=tmp_path)
    store = cache.pubsub

    rows = [
        (
            42,
            "gadget",
            2,
            12,
            2,
            1,
            1,
            0,
        )
    ]

    class FakeCursor:
        async def fetchall(self):
            return rows

    class FakeDB:
        async def execute(self, sql, params=None):
            return FakeCursor()

    class FakeConnect:
        async def __aenter__(self):
            return FakeDB()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    monkeypatch.setattr(cache, "initialize", lambda: asyncio.sleep(0))
    monkeypatch.setattr(cache, "_connect", lambda: FakeConnect())

    items = await store.list_pubsub_interest_items()

    assert items == [
        {
            "qid": "Q42",
            "session_rows": 2,
            "lease_rows": 2,
            "total_priority": 12,
            "owner_count": 1,
            "wants_content": True,
            "wants_inlinks": False,
            "workers": [
                {
                    "worker_id": "gadget",
                    "session_rows": 2,
                    "total_priority": 12,
                    "wants_content": True,
                    "wants_content_rows": 2,
                    "wants_inlinks": False,
                    "wants_inlinks_rows": 1,
                }
            ],
        }
    ]


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_pubsub_stats_accepts_datetime_thresholds(monkeypatch, tmp_path):
    cache = EvaluationCache(db_path=tmp_path)
    store = cache.pubsub

    class FakeCursor:
        def __init__(self, row=None, rows=None):
            self._row = row
            self._rows = rows or []

        async def fetchone(self):
            return self._row

        async def fetchall(self):
            return self._rows

    class FakeDB:
        async def execute(self, sql, params=None):
            if "COUNT(*)," in sql:
                return FakeCursor((3, 2, 1, 100, 200, 0, 0, 0, 0))
            if "SELECT owner_id, COUNT(*)" in sql:
                return FakeCursor(rows=[("gadget", 1), ("report", 1)])
            return FakeCursor(rows=[(0, 0), (1, 2)])

    class FakeConnect:
        async def __aenter__(self):
            return FakeDB()

        async def __aexit__(self, exc_type, exc, tb):
            return False

    monkeypatch.setattr(cache, "initialize", lambda: asyncio.sleep(0))
    monkeypatch.setattr(cache, "_connect", lambda: FakeConnect())

    stats = await store.pubsub_stats()

    assert stats["entries"] == 3
    assert stats["distinct_sessions"] == 2
    assert stats["oldest_expires_at"] == 100
    assert stats["newest_expires_at"] == 200
    assert stats["by_owner"] == {"gadget": 1, "report": 1}


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_clear_removes_rows(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)

    await _upsert_content(cache, qid="Q42", n1=NotabilityLevel.WEAK, content_last_revid=123)
    await cache.upsert_inlinks_many([
        SimpleNamespace(
            qid="Q42",
            n3_inlinks=NotabilityLevel.NONE,
            inlinks_count=0,
            inlinks_last_evaluated=456,
        )
    ])

    await cache.clear()

    assert await cache.get("Q42") == (None, None, None)
    stats = await cache.stats()
    assert stats["evaluations"]["entries"] == 0


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_clear_content_last_revids_keeps_inlinks_and_recent_changes(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)

    await _upsert_content(
        cache,
        qid="Q42",
        n1=NotabilityLevel.WEAK,
        content_last_revid=123,
        recent_changes_last_revid=456,
    )
    await cache.upsert_inlinks_many([
        SimpleNamespace(
            qid="Q42",
            n3_inlinks=NotabilityLevel.NONE,
            inlinks_count=0,
            inlinks_last_evaluated=999,
        )
    ])

    updated = await cache.clear_content_last_revids(["Q42"])
    row, content_last_revid, recent_changes_last_revid = await cache.get("Q42")

    assert updated == 1
    assert row is not None
    assert row.n1 == NotabilityLevel.WEAK
    assert content_last_revid is None
    assert recent_changes_last_revid == 456


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_delete_content_many_removes_rows(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)

    await _upsert_content(cache, qid="Q42", n1=NotabilityLevel.WEAK, content_last_revid=123)
    await cache.upsert_inlinks_many([
        SimpleNamespace(
            qid="Q42",
            n3_inlinks=NotabilityLevel.NONE,
            inlinks_count=0,
            inlinks_last_evaluated=456,
        )
    ])

    deleted = await cache.delete_content_many(["Q42"])
    row, content_last_revid, recent_changes_last_revid = await cache.get("Q42")

    assert deleted == 1
    assert row is not None
    assert row.content_last_revid is None
    assert row.inlinks_count == 0
    assert content_last_revid is None
    assert recent_changes_last_revid == 456


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_upsert_inlinks_many_refreshes_last_evaluated(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)

    item = SimpleNamespace(qid="Q42", n3_inlinks=NotabilityLevel.STRONG, inlinks_count=1)

    await cache.upsert_inlinks_many([item])
    async with cache._connect() as db:
        cursor = await db.execute(
            "SELECT n3_inlinks, inlinks_last_evaluated FROM inlinks_cache WHERE qid = 42"
        )
        before = await cursor.fetchone()
    assert before is not None

    await asyncio.sleep(0.01)
    await cache.upsert_inlinks_many([item])
    async with cache._connect() as db:
        cursor = await db.execute(
            "SELECT n3_inlinks, inlinks_last_evaluated FROM inlinks_cache WHERE qid = 42"
        )
        after = await cursor.fetchone()

    assert after is not None
    assert after[0] == before[0]
    assert after[1] > before[1]


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_cache_upsert_inlinks_many_preserves_nullable_count(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)

    item = SimpleNamespace(qid="Q42", n3_inlinks=NotabilityLevel.UNKNOWN, inlinks_count=None)

    await cache.upsert_inlinks_many([item])
    row, _, _ = await cache.get("Q42")

    assert row is not None
    assert row.inlinks_count is None


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_list_inlinks_work_candidates_orders_by_last_evaluated(tmp_path, monkeypatch):
    cache = EvaluationCache(db_path=tmp_path)
    await cache.initialize()
    await cache.clear()
    monkeypatch.setattr(evaluation_cache_module.time, "time", lambda: 1000)

    await _upsert_content(cache, qid="Q1")
    await _upsert_content(cache, qid="Q2")
    await cache.upsert_inlinks_many([
        SimpleNamespace(qid="Q1", n3_inlinks=NotabilityLevel.NONE, inlinks_count=0, inlinks_last_evaluated=50),
        SimpleNamespace(qid="Q2", n3_inlinks=NotabilityLevel.NONE, inlinks_count=0, inlinks_last_evaluated=950),
    ])
    manager = await _create_interest_session(
        cache,
        qids=["Q1", "Q2"],
        wants_inlinks=True,
    )
    try:
        rows = await cache.list_inlinks_work_candidates(limit=2)

        assert [row[0] for row in rows] == ["Q1", "Q2"]
    finally:
        await manager.close()


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_list_inlinks_work_candidates_requires_active_interest(tmp_path, monkeypatch):
    cache = EvaluationCache(db_path=tmp_path)
    await cache.initialize()
    await cache.clear()
    monkeypatch.setattr(evaluation_cache_module.time, "time", lambda: 1000)

    await _upsert_content(cache, qid="Q1", deleted=True)
    await _upsert_content(cache, qid="Q2")
    manager = await _create_interest_session(
        cache,
        qids=["Q1"],
        wants_inlinks=True,
    )
    try:
        rows = await cache.list_inlinks_work_candidates(limit=10)

        assert [row[0] for row in rows] == ["Q1"]
        assert all(row[2] > 0 for row in rows)
        assert rows[0][1] is None
    finally:
        await manager.close()


@pytest.mark.asyncio
async def test_interest_manager_purges_owner_interest_on_start(monkeypatch):
    from wd_notability.interest import InterestManager

    calls: list[tuple[str, str]] = []

    class FakePubsub:
        async def delete_interest_for_owner(self, *, owner_id: str) -> int:
            calls.append(("delete_interest_for_owner", owner_id))
            return 7

        async def delete_pubsub_interest_for_worker(self, *, worker_id: str) -> int:
            calls.append(("delete_pubsub_interest_for_worker", worker_id))
            return 3

    manager = InterestManager(
        FakePubsub(),
        worker_id="gadget:sub",
        priority=10,
        wants_content=True,
    )

    await manager.start()
    await manager.close()

    assert calls[0] == ("delete_interest_for_owner", "gadget")
    assert calls[-1] == ("delete_pubsub_interest_for_worker", "gadget:sub")


@pytest.mark.asyncio
async def test_interest_manager_current_is_union_of_active_sessions():
    from wd_notability.interest import InterestManager

    manager = InterestManager(
        SimpleNamespace(),
        worker_id="web",
        priority=10,
        wants_content=True,
    )
    first = manager.create_session()
    second = manager.create_session()

    async def apply_queued_messages() -> None:
        while not manager._queue.empty():
            message = manager._queue.get_nowait()
            assert message is not None
            manager._apply_message(message)

    await first.replace(["Q42", "Q99"])
    await second.replace(["Q42"])
    await apply_queued_messages()
    assert manager.current == {42, 99}

    await first.close()
    await apply_queued_messages()
    assert manager.current == {42}

    await second.close()
    await apply_queued_messages()
    assert manager.current == set()


@pytest.mark.asyncio
async def test_interest_manager_flush_records_interest_started(monkeypatch):
    from wd_notability.interest import InterestManager

    started: list[dict[str, object]] = []
    expired: list[dict[str, object]] = []

    class FakeTrace:
        async def record_interest_started_many(self, **kwargs):
            started.append(dict(kwargs))
            return len(kwargs["qids"])

        async def record_interest_expired_many(self, **kwargs):
            expired.append(dict(kwargs))
            return len(kwargs["qids"])

    class FakePubsub:
        cache = SimpleNamespace(item_trace=FakeTrace())

        async def upsert_interest_rows(self, **kwargs):
            return len(kwargs["qids"])

        async def delete_interest_rows(self, **kwargs):
            return len(kwargs["qids"])

    manager = InterestManager(
        FakePubsub(),
        worker_id="web",
        priority=10,
        wants_content=True,
    )
    manager.current.update({42, 99})
    manager.persisted.update({7})

    await manager._flush()

    assert started == [
        {
            "worker_name": "web",
            "qids": (42, 99),
            "interest_type": "web",
            "details": {
                "worker_id": "web",
                "priority": 10,
                "wants_content": True,
                "wants_inlinks": False,
            },
        }
    ]
    assert expired == [
        {
            "worker_name": "web",
            "qids": (7,),
            "interest_type": "web",
            "details": {
                "worker_id": "web",
                "priority": 10,
                "wants_content": True,
                "wants_inlinks": False,
            },
        }
    ]


@pytest.mark.asyncio
async def test_interest_manager_retries_failed_database_flush(monkeypatch):
    from wd_notability.interest import InterestManager
    from wd_notability.interest import manager as manager_module

    attempts = 0

    class FakePubsub:
        async def upsert_interest_rows(self, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise RuntimeError("database unavailable")
            return len(kwargs["qids"])

    monkeypatch.setattr(
        manager_module, "_DB_FLUSH_RETRY_DELAYS_SECONDS", (0.0, 0.0))
    manager = InterestManager(
        FakePubsub(),
        worker_id="inlinks",
        priority=1,
        wants_content=True,
    )
    manager.current.add(42)

    flushed = await manager._flush()

    assert flushed is True
    assert attempts == 3
    assert manager.persisted == {42}
    assert manager._flush_failures == 0


@pytest.mark.asyncio
async def test_interest_manager_drops_exhausted_flush_without_marking_persisted(monkeypatch):
    from wd_notability.interest import InterestManager
    from wd_notability.interest import manager as manager_module

    attempts = 0

    class FakePubsub:
        async def upsert_interest_rows(self, **kwargs):
            nonlocal attempts
            attempts += 1
            raise RuntimeError("database unavailable")

    monkeypatch.setattr(manager_module, "_DB_FLUSH_ATTEMPTS", 2)
    monkeypatch.setattr(
        manager_module, "_DB_FLUSH_RETRY_DELAYS_SECONDS", (0.0,))
    manager = InterestManager(
        FakePubsub(),
        worker_id="inlinks",
        priority=1,
        wants_content=True,
    )
    manager.current.add(42)

    flushed = await manager._flush()

    assert flushed is False
    assert attempts == 2
    assert manager.persisted == set()
    assert manager._flush_failures == 1


@pytest.mark.asyncio
async def test_interest_manager_close_records_interest_expired(monkeypatch):
    from wd_notability.interest import InterestManager

    expired: list[dict[str, object]] = []

    class FakeTrace:
        async def record_interest_expired_many(self, **kwargs):
            expired.append(dict(kwargs))
            return len(kwargs["qids"])

    class FakePubsub:
        cache = SimpleNamespace(item_trace=FakeTrace())

        async def delete_pubsub_interest_for_worker(self, *, worker_id: str):
            return 2

    manager = InterestManager(
        FakePubsub(),
        worker_id="web",
        priority=10,
        wants_content=True,
    )
    manager.persisted.update({42, 99})

    await manager.close()

    assert expired == [
        {
            "worker_name": "web",
            "qids": (42, 99),
            "interest_type": "web",
            "details": {
                "worker_id": "web",
                "priority": 10,
                "wants_content": True,
                "wants_inlinks": False,
            },
        }
    ]


@pytest.mark.asyncio
@pytest.mark.user_db
async def test_creation_metadata_uses_recent_changes_without_content_rows(tmp_path):
    cache = EvaluationCache(db_path=tmp_path)
    await cache.initialize()

    future_start = "2030-01-01T00:00:00Z"
    future_end = "2030-01-02T00:00:00Z"

    await cache.upsert_creation_metadata_many([
        SimpleNamespace(qid="Q999999991", creation_time=1893456000, creator_actor_id=77),
        SimpleNamespace(qid="Q999999992", creation_time=1893456600, creator_actor_id=88),
    ])

    rows = await cache.list_creation_metadata(start=future_start, end=future_end)
    by_qid = {row.qid: row for row in rows}

    assert set(by_qid) == {"Q999999991", "Q999999992"}
    assert by_qid["Q999999991"].creator_actor_id == 77
    assert by_qid["Q999999991"].creation_time == 1893456000

    many = await cache.get_creation_metadata_many(["Q999999991", "Q999999992"])
    assert many["Q999999991"].creator_actor_id == 77
    assert many["Q999999992"].creation_time == 1893456600


@pytest.mark.asyncio
async def test_list_creation_metadata_binds_datetime_window_filters():
    captured: dict[str, object] = {}

    class FakeCursor:
        async def fetchall(self):
            return [(999999991, 77, datetime(2030, 1, 1, tzinfo=UTC))]

    class FakeDB:
        async def execute(self, query, params):  # noqa: ANN001
            captured["query"] = query
            captured["params"] = params
            return FakeCursor()

    class FakeConnect:
        async def __aenter__(self):
            return FakeDB()

        async def __aexit__(self, exc_type, exc, tb):
            return None

    class FakeCache:
        async def initialize(self):
            return None

        def _as_uint32(self, value, field_name):  # noqa: ANN001
            return int(value)

        def _connect(self):
            return FakeConnect()

    rows = await creation_cache.list_creation_metadata(
        FakeCache(),
        start="2026-08-18T08:31:55Z",
        end="2026-08-18T20:31:55Z",
    )

    assert [row.qid for row in rows] == ["Q999999991"]
    assert captured["params"][0] == datetime(2026, 8, 18, 8, 31, 55, tzinfo=UTC)
    assert captured["params"][1] == datetime(2026, 8, 18, 20, 31, 55, tzinfo=UTC)
