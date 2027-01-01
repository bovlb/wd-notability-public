import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from wd_notability import cache_state
from wd_notability.content import backfill, worker
from wd_notability.models import NotabilityLevel as Level


class Clock(datetime):
    @classmethod
    def now(cls, tz):
        return cls(2026, 12, 22, 12, tzinfo=tz)


@pytest.fixture
def scan_cache(monkeypatch):
    # Exercise the read-only range query with a small, isolated SQL fixture.
    db = sqlite3.connect(":memory:")
    db.executescript("""
        CREATE TABLE creation_metadata (qid INTEGER PRIMARY KEY, creation_time TEXT);
        CREATE TABLE content_evaluation (
            qid INTEGER PRIMARY KEY, deleted INTEGER DEFAULT 0,
            redirect_target INTEGER, n1 INTEGER, n2a INTEGER, n2b INTEGER
        );
    """)
    state = {}

    async def execute(sql, args):
        params = [arg.isoformat() if isinstance(arg, datetime) else arg for arg in args]
        rows = db.execute(sql, params).fetchall()
        return SimpleNamespace(fetchall=AsyncMock(return_value=[
            (datetime.fromisoformat(row[0]), *row[1:]) for row in rows
        ]))

    @asynccontextmanager
    async def connect():
        yield SimpleNamespace(execute=execute)

    async def save(cache, key, value):
        state[key] = value

    monkeypatch.setattr(backfill, "datetime", Clock)
    monkeypatch.setattr(cache_state, "get_lookup_state", AsyncMock(side_effect=lambda cache, key: state.get(key)))
    monkeypatch.setattr(cache_state, "set_lookup_state", save)
    try:
        yield db, SimpleNamespace(_connect=connect), state
    finally:
        db.close()


@pytest.mark.asyncio
async def test_backfill_creation_cutoff_ties_and_restart(scan_cache):
    db, cache, state = scan_cache
    cutoff = datetime(2026, 12, 22, 11)
    earlier = cutoff - timedelta(microseconds=1)
    db.executemany("INSERT INTO creation_metadata VALUES (?, ?)", [
        (1, cutoff.isoformat()), (2, earlier.isoformat()), (3, earlier.isoformat()),
        (4, (cutoff + timedelta(microseconds=1)).isoformat()), (5, None),
    ])
    # Q1 (universe), Q2 (Earth), Q3 (life) are sample records.
    scan = backfill.ContentBackfill(cache)
    assert await scan.select(1, set()) == ["Q2"]
    assert not state  # No checkpoint for unfinished work.
    assert await scan.select(1, set()) == ["Q3"]
    restarted = backfill.ContentBackfill(cache)
    assert await restarted.select(1, set()) == ["Q3"]
    assert await restarted.select(1, set()) == ["Q1"]
    assert await restarted.select(1, set()) == []
    assert restarted.next_scan > 0
    # A late record behind the cursor is revisited after the daily rewind.
    db.execute("INSERT INTO creation_metadata VALUES (42, ?)", (earlier.isoformat(),))
    resumed = backfill.ContentBackfill(cache)
    assert await resumed.select(1, set()) == []
    assert resumed.caught_up_at == restarted.caught_up_at
    resumed.caught_up_at -= 86401
    resumed.next_scan = 0
    assert await resumed.select(1, set()) == []
    assert await backfill.ContentBackfill(cache).select(1, {"Q2", "Q3"}) == []
    assert await backfill.ContentBackfill(cache).select(3, {"Q2", "Q3"}) == ["Q42"]  # Douglas Adams


@pytest.mark.asyncio
async def test_backfill_only_unknown_n12_and_unclaimed(scan_cache):
    db, cache, _ = scan_cache
    db.executemany("INSERT INTO creation_metadata VALUES (?, '2026-12-20T00:00:00')",
                   [(i,) for i in range(1, 9)])
    db.executemany("INSERT INTO content_evaluation VALUES (?, ?, ?, ?, ?, ?)", [
        (1, 1, None, None, None, None),
        (2, 0, 42, None, None, None),  # redirect to Douglas Adams
        (3, 0, None, Level.STRONG, Level.UNKNOWN, Level.NONE),
        (4, 0, None, Level.UNKNOWN, Level.STRONG, Level.STRONG),
        (5, 0, None, Level.NONE, Level.NONE, Level.NONE),
        (6, 0, None, Level.NONE, Level.UNKNOWN, Level.STRONG),
    ])
    scan = backfill.ContentBackfill(cache)
    # Synthetic test IDs for the incomplete, in-flight and missing rows.
    incomplete, claimed, missing = (f"Q{number}" for number in (6, 7, 8))
    assert await scan.select(10, {claimed}) == [incomplete, missing]


@pytest.mark.asyncio
async def test_dispatcher_gives_interest_priority_and_limits_background(monkeypatch):
    queue = asyncio.Queue(maxsize=5)
    wake = asyncio.Event()
    wake.set()
    # Q1 (universe) has interest. Q2 (Earth) is background work.
    select = AsyncMock(side_effect=[([["Q1"]], 0), ([], 0), ([], 0), asyncio.CancelledError()])
    scan = AsyncMock(return_value=["Q2"])
    monkeypatch.setattr(worker, "_select_content_batches", select)
    monkeypatch.setattr(worker.ContentBackfill, "select", scan)
    monkeypatch.setattr(worker, "CONTENT_INFLIGHT_QIDS", set())
    batches = []

    async def take_batch(*args, **kwargs):
        batches.append(queue.get_nowait())
        wake.set()

    monkeypatch.setattr(worker, "_record_content_batch_events", take_batch)
    with pytest.raises(asyncio.CancelledError):
        await worker._dispatcher_loop(queue, wake, poll_seconds=0.1, worker_count=2)
    assert [batch.source_label for batch in batches] == ["pubsub", "backfill"]
    scan.assert_awaited_once_with(worker.DEFAULT_BATCH_SIZE, {"Q1"})


@pytest.mark.asyncio
async def test_inlinks_scan_has_independent_cursor_and_same_cutoff(scan_cache):
    db, cache, state = scan_cache
    db.executescript("""
        ALTER TABLE content_evaluation ADD COLUMN content_last_revid INTEGER;
        CREATE TABLE inlinks_cache (qid INTEGER PRIMARY KEY, n3_inlinks INTEGER);
    """)
    db.executemany("INSERT INTO creation_metadata VALUES (?, ?)", [
        (i, "2026-12-22T11:00:00" if i < 9 else "2026-12-22T11:00:01")
        for i in range(1, 10)
    ])
    db.executemany("INSERT INTO content_evaluation (qid, content_last_revid, n1) VALUES (?, ?, ?)",
                   [(i, None if i == 4 else 123, Level.STRONG) for i in range(1, 10)])
    db.execute("UPDATE content_evaluation SET deleted=1 WHERE qid=5")
    db.execute("UPDATE content_evaluation SET redirect_target=1 WHERE qid=6")
    db.executemany("INSERT INTO inlinks_cache VALUES (?, ?)",
                   [(2, Level.UNKNOWN), (3, Level.NONE), (7, Level.STRONG)])
    state[cache_state.CONTENT_BACKFILL_KEY] = "unrelated"
    scan = backfill.InlinksBackfill(cache)
    # Universe and Earth are eligible even with strong content.
    claimed = f"Q{8}"
    assert await scan.select(10, {claimed}) == ["Q1", "Q2"]
    assert await scan.select(10, set()) == []
    assert state[cache_state.CONTENT_BACKFILL_KEY] == "unrelated"
    assert await backfill.InlinksBackfill(cache).select(10, set()) == []


@pytest.mark.asyncio
async def test_inlinks_backfill_uses_cached_evidence_without_publishing(monkeypatch):
    from wd_notability.inlinks import pipeline

    worker = pipeline.InlinksPipeline()
    worker._interest_loaded = True
    targets = [f"Q{i}" for i in range(1, 6)]
    known, missing = "Q42", "Q1"  # Douglas Adams, universe
    source = SimpleNamespace(
        count_inlinks=AsyncMock(return_value=(dict(zip(targets, [0, 100, 1, 1, 1])), {})),
        get_contexts=AsyncMock(return_value={
            targets[2]: {"inlinks": [known]},
            targets[3]: {"inlinks": [missing]},
            targets[4]: {"inlinks": [known], "truncated": True},
        }),
    )
    write = AsyncMock()
    read = AsyncMock(return_value={known: Level.WEAK})
    monkeypatch.setattr(pipeline, "INLINKS_SOURCE", source)
    monkeypatch.setattr(pipeline, "cache", SimpleNamespace(upsert_inlinks_many=write))
    monkeypatch.setattr(pipeline, "_get_inlinks_n12_many", read)
    assert await worker._backfill_batch(targets) == 3
    assert not worker.blackboard.snapshot()
    source.get_contexts.assert_awaited_once_with(targets[2:])
    read.assert_awaited_once_with([known, missing])
    assert write.await_args.kwargs == {"only_unknown": True}
    assert [(item.qid, item.n3_inlinks) for item in write.await_args.args[0]] == [
        (targets[0], Level.NONE), (targets[1], Level.STRONG), (targets[2], Level.WEAK),
    ]


@pytest.mark.asyncio
async def test_inlinks_backfill_yields_to_live_counts_and_graphs(monkeypatch):
    from wd_notability.inlinks.pipeline import InlinksPipeline

    worker = InlinksPipeline()
    worker._interest_loaded = True
    target = "Q42"  # Douglas Adams
    worker.blackboard.apply_interest([target])

    async def finish_live_work(seconds):
        if worker.blackboard.snapshot()[target].inlinks_count is None:
            worker.blackboard.record_count(target, 1)
        else:
            worker.stop()

    wait = AsyncMock(side_effect=finish_live_work)
    monkeypatch.setattr(worker, "_sleep_or_stop", wait)
    assert not await worker._wait_for_spare_capacity()
    assert wait.await_count == 2


@pytest.mark.asyncio
async def test_inlinks_backfill_preserves_concurrent_live_result(monkeypatch):
    from wd_notability.evaluation_cache import EvaluationCache

    cache = EvaluationCache()
    cache._initialized = True
    cache._backend_name = "sqlite"
    db = sqlite3.connect(":memory:")
    db.execute("""CREATE TABLE inlinks_cache (
        qid INTEGER PRIMARY KEY, inlinks_count INTEGER, n3_inlinks INTEGER,
        inlinks_last_evaluated TEXT)""")
    db.executemany("INSERT INTO inlinks_cache VALUES (?, 7, ?, 'original')",
                   [(1, Level.STRONG), (2, Level.UNKNOWN)])

    async def execute(sql, params):
        rows = db.execute(sql, [str(p) if isinstance(p, datetime) else p for p in params]).fetchall()
        return SimpleNamespace(fetchall=AsyncMock(return_value=rows))

    @asynccontextmanager
    async def connect():
        yield SimpleNamespace(execute=execute, commit=AsyncMock())

    monkeypatch.setattr(cache, "_connect", connect)
    monkeypatch.setattr(cache, "publish_cache_changes", AsyncMock())
    try:
        await cache.upsert_inlinks_many([
            SimpleNamespace(qid=f"Q{i}", inlinks_count=0, n3_inlinks=Level.NONE)
            for i in range(1, 4)
        ], only_unknown=True)
        assert db.execute("""
            SELECT inlinks_count, n3_inlinks, inlinks_last_evaluated='original'
            FROM inlinks_cache ORDER BY qid
        """).fetchall() == [(7, Level.STRONG, 1), (0, Level.NONE, 0), (0, Level.NONE, 0)]
    finally:
        db.close()
