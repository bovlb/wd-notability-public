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
