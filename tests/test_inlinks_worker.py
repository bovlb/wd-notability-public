import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest


@pytest.mark.asyncio
async def test_inlinks_worker_queue_stats_returns_priority_depths(monkeypatch):
    from wd_notability.inlinks import worker as inlinks_module

    class FakeCache:
        class interest:
            @staticmethod
            async def count_interest_inlinks_targets():
                return 11

    monkeypatch.setattr(inlinks_module, "cache", FakeCache())

    stats = await inlinks_module.queue_stats()

    assert stats == {"total": 11}


@pytest.mark.asyncio
async def test_inlinks_worker_work_pass_forwards_limit(monkeypatch):
    from wd_notability.inlinks import worker as inlinks_module

    recorded = {}

    async def fake_run_inlinks_pass(*, limit=None):
        recorded["limit"] = limit
        return 7

    monkeypatch.setattr(inlinks_module, "_run_inlinks_pass", fake_run_inlinks_pass)

    processed = await inlinks_module.work_inlinks_pass(batch_size=25, limit=9)

    assert processed == 7
    assert recorded["limit"] == 9


@pytest.mark.asyncio
async def test_inlinks_worker_evaluate_many_delegates_to_pass(monkeypatch):
    from wd_notability.inlinks import worker as inlinks_module

    recorded = {}

    async def fake_run_inlinks_pass(*, limit=None):
        recorded["limit"] = limit
        return 3

    monkeypatch.setattr(inlinks_module, "_run_inlinks_pass", fake_run_inlinks_pass)

    processed, finalized = await inlinks_module.evaluate_inlinks_many(["Q1", "bad", "Q2"])

    assert processed == 3
    assert finalized == 0
    assert recorded["limit"] == 2


def test_inlinks_worker_loop_delegates_to_pipeline(monkeypatch):
    import datetime

    if not hasattr(datetime, "UTC"):
        datetime.UTC = datetime.timezone.utc

    from wd_notability.inlinks import worker as inlinks_module

    called = {}

    class DummyLock:
        def __enter__(self):
            called["locked"] = True
            return self

        def __exit__(self, exc_type, exc, tb):
            called["unlocked"] = True
            return False

    async def fake_run_inlinks_pipeline():
        called["pipeline"] = True

    monkeypatch.setattr(
        inlinks_module,
        "acquire_file_lock",
        lambda *_args, **_kwargs: DummyLock(),
    )
    monkeypatch.setattr(inlinks_module, "_run_inlinks_pipeline", fake_run_inlinks_pipeline)

    asyncio.run(inlinks_module.inlinks_worker_loop(batch_size=3, run_interval_seconds=7.0))

    assert called["locked"] is True
    assert called["pipeline"] is True
    assert called["unlocked"] is True


def test_inlinks_worker_loop_restarts_failed_pipeline(monkeypatch):
    import datetime

    if not hasattr(datetime, "UTC"):
        datetime.UTC = datetime.timezone.utc

    from wd_notability.inlinks import worker as inlinks_module

    calls = 0
    delays: list[float] = []

    class DummyLock:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    async def fake_run_inlinks_pipeline():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("stage failed")

    async def fake_sleep(delay):
        delays.append(delay)

    monkeypatch.setattr(
        inlinks_module, "acquire_file_lock", lambda *_args, **_kwargs: DummyLock())
    monkeypatch.setattr(
        inlinks_module, "_run_inlinks_pipeline", fake_run_inlinks_pipeline)
    monkeypatch.setattr(inlinks_module.asyncio, "sleep", fake_sleep)

    asyncio.run(inlinks_module.inlinks_worker_loop())

    assert calls == 2
    assert delays == [1.0]


def test_inlinks_blackboard_skips_graph_fetch_for_zero_counts():
    from wd_notability.inlinks.blackboard import InlinksBlackboard

    board = InlinksBlackboard()
    board.apply_interest(["Q1"], observed_at=100)
    board.record_count("Q1", 0, observed_at=101)

    assert board.graph_candidates(stale_after_seconds=0) == []
    assert [entry.qid for entry in board.evaluation_candidates(stale_after_seconds=0)] == ["Q1"]


def test_inlinks_pipeline_caps_total_slow_horse_weight_in_count_batch():
    from wd_notability.inlinks.pipeline import InlinksPipeline

    pipeline = InlinksPipeline()
    pipeline._count_slow_horses = {
        "Q1": 12,
        "Q2": 10,
        "Q3": 5,
        "Q4": 4,
    }

    selected, dropped = pipeline._select_count_candidates(["Q1", "Q2", "Q3", "Q4", "Q5"])

    assert selected == ["Q1", "Q2", "Q5"]
    assert dropped == ["Q3", "Q4"]


def test_inlinks_pipeline_logs_dropped_slow_horses(caplog):
    from wd_notability.inlinks.pipeline import InlinksPipeline

    pipeline = InlinksPipeline()
    pipeline._count_slow_horses = {
        "Q1": 30,
    }

    with caplog.at_level("WARNING"):
        selected, dropped = pipeline._select_count_candidates(["Q1", "Q2"])

    assert selected == ["Q2"]
    assert dropped == ["Q1"]
    assert any(
        "dropped slow-horse candidate(s)" in record.message
        for record in caplog.records
    )


def test_inlinks_pipeline_timeout_penalty_scales_with_batch_size():
    from wd_notability.inlinks.pipeline import InlinksPipeline

    pipeline = InlinksPipeline()
    pipeline._record_count_timeout(["Q1", "Q2", "Q3"])

    assert pipeline._count_slow_horses == {
        "Q1": 3,
        "Q2": 3,
        "Q3": 3,
    }


def test_inlinks_pipeline_forces_one_candidate_when_everything_is_slow(caplog):
    from wd_notability.inlinks.pipeline import InlinksPipeline

    pipeline = InlinksPipeline()
    pipeline._count_slow_horses = {
        "Q1": 30,
        "Q2": 31,
    }

    with caplog.at_level("INFO"):
        selected, dropped = pipeline._select_count_candidates(["Q1", "Q2"])

    assert selected == ["Q1"]
    assert dropped == ["Q2"]
    assert any(
        "forced a slow-horse fallback candidate" in record.message
        for record in caplog.records
    )


@pytest.mark.asyncio
async def test_inlinks_pipeline_emits_count_timeout_item_trace(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline

    captured: list[list[object]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeCache:
        item_trace = FakeTrace()

    pipeline = inlinks_pipeline.InlinksPipeline()
    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())

    await pipeline._emit_count_timeout_trace(["Q1", "Q2"])

    assert [[record.event_type for record in batch] for batch in captured] == [
        ["count_timed_out", "count_timed_out"],
    ]
    assert captured[0][0].details == {
        "qid_count": 2,
        "source": "count_inlinks",
        "timeout": True,
    }


@pytest.mark.asyncio
async def test_inlinks_pipeline_emits_graph_timeout_item_trace(monkeypatch, caplog):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.inlinks.blackboard import InlinksBlackboard
    from wd_notability.inlinks.source import InlinksReplicaTimeoutError

    captured: list[list[object]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeCache:
        item_trace = FakeTrace()

    class FakeSource:
        async def get_contexts(self, qids):
            raise InlinksReplicaTimeoutError("graph timeout")

    pipeline = inlinks_pipeline.InlinksPipeline()
    pipeline.blackboard = InlinksBlackboard()
    pipeline.blackboard.apply_interest(["Q1"], observed_at=100)
    pipeline.blackboard.record_count("Q1", 3, observed_at=101)
    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_SOURCE", FakeSource())

    with caplog.at_level("WARNING"):
        changed, refreshed, calls, empty_qids = await inlinks_pipeline._fetch_graph_candidates(
            pipeline,
            ["Q1"],
        )

    assert changed is False
    assert refreshed == 0
    assert calls == 1
    assert empty_qids == []
    assert any(
        "Inlinks graph fetch timed out for 1 candidate(s)" in record.message
        for record in caplog.records
    )
    assert [batch[0].event_type for batch in captured] == [
        "work_claimed",
        "graph_timed_out",
    ]
    assert captured[-1][0].details == {
        "qid_count": 1,
        "source": "graph_fetch",
        "timeout": True,
    }


def test_inlinks_blackboard_evaluation_candidates_prioritize_never_then_unknown_then_resolved(monkeypatch):
    from wd_notability.inlinks import blackboard as blackboard_module
    from wd_notability.inlinks.blackboard import InlinksBlackboard
    from wd_notability.models import NotabilityLevel

    monkeypatch.setattr(blackboard_module, "time", lambda: 1000.0)

    board = InlinksBlackboard()
    board.apply_interest(["Q1", "Q2", "Q3"], observed_at=100)
    board.record_count("Q1", 3, observed_at=101)
    board.record_graph("Q1", ["Q10"], observed_at=102)

    board.record_count("Q2", 3, observed_at=103)
    board.record_graph("Q2", ["Q11"], observed_at=104)
    board._entries["Q2"] = replace(
        board._entries["Q2"],
        evaluated_at=105,
        inlinks_count=3,
    )
    board._entries["Q2"] = replace(
        board._entries["Q2"],
        n3_inlinks=NotabilityLevel.UNKNOWN,
    )

    board.record_count("Q3", 3, observed_at=106)
    board.record_graph("Q3", ["Q12"], observed_at=107)
    board._entries["Q3"] = replace(
        board._entries["Q3"],
        evaluated_at=108,
        inlinks_count=3,
    )

    assert [entry.qid for entry in board.evaluation_candidates(stale_after_seconds=2)] == [
        "Q1",
        "Q2",
        "Q3",
    ]


def test_inlinks_blackboard_parks_evaluation_until_dirtied():
    from wd_notability.inlinks.blackboard import InlinksBlackboard
    from wd_notability.models import NotabilityLevel

    board = InlinksBlackboard()
    board.apply_interest(["Q1"], observed_at=100)
    board.record_count("Q1", 3, observed_at=101)
    board.record_graph("Q1", ["Q2"], observed_at=102)

    assert [entry.qid for entry in board.evaluation_candidates(stale_after_seconds=0)] == ["Q1"]

    board.mark_evaluated(
        "Q1",
        observed_at=103,
        n3_inlinks=NotabilityLevel.UNKNOWN,
    )
    assert board.evaluation_candidates(stale_after_seconds=0) == []

    assert board.record_graph("Q1", ["Q2"], observed_at=104) is False
    assert board.snapshot()["Q1"].graph_fetched_at == 104
    assert board.evaluation_candidates(stale_after_seconds=0) == []

    assert board.mark_evaluation_dirty("Q1") is True
    assert [entry.qid for entry in board.evaluation_candidates(stale_after_seconds=0)] == ["Q1"]


@pytest.mark.asyncio
async def test_inlinks_interest_fetcher_traces_new_and_leaving_qids(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.inlinks.blackboard import InlinksBoardEntry

    captured: list[list[object]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeCache:
        item_trace = FakeTrace()

    pipeline = inlinks_pipeline.InlinksPipeline()
    pipeline.blackboard._entries["Q1"] = InlinksBoardEntry(qid="Q1", interest_seen_at=90)

    async def fake_list_interest_inlinks_rows():
        return [("Q2", 0, None, None, None)]

    async def fake_sleep_or_stop(seconds):
        pipeline._stop.set()
        return 0

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "_list_interest_inlinks_rows", fake_list_interest_inlinks_rows)
    monkeypatch.setattr(inlinks_pipeline, "time", lambda: 100.0)
    monkeypatch.setattr(pipeline, "_sleep_or_stop", fake_sleep_or_stop)

    await pipeline.interest_fetcher()

    assert [[record.event_type for record in batch] for batch in captured] == [
        ["interest_started"],
        ["interest_expired"],
    ]
    assert captured[0][0].qid == "Q2"
    assert captured[1][0].qid == "Q1"


@pytest.mark.asyncio
async def test_inlinks_pipeline_tight_n12_helper_uses_only_content_and_inlinks_tables(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.models import NotabilityLevel

    class _FakeCursor:
        def __init__(self, rows):
            self._rows = rows

        async def fetchall(self):
            return list(self._rows)

    class _FakeDB:
        def __init__(self):
            self.executed = []

        async def execute(self, sql, params=None):
            self.executed.append((sql, tuple(params or ())))
            return _FakeCursor([
                (1, 1, 1, 0, 0),
                (2, None, None, None, None),
            ])

    class _FakeCache:
        def __init__(self, db):
            self._db = db

        def _parse_qid(self, qid):
            return int(qid[1:])

        @asynccontextmanager
        async def _connect(self):
            yield self._db

    db = _FakeDB()
    monkeypatch.setattr(inlinks_pipeline, "cache", _FakeCache(db))

    levels = await inlinks_pipeline._get_inlinks_n12_many(["Q1", "Q2"])

    assert levels == {
        "Q1": NotabilityLevel.PARTIAL_WEAK,
        "Q2": NotabilityLevel.UNKNOWN,
    }
    sql, params = db.executed[0]
    assert "LEFT JOIN content_evaluation ce" in sql
    assert "recent_changes_cache" not in sql
    assert "osm_usage" not in sql
    assert "sdc_usage" not in sql
    assert "wiki_subscribers" not in sql
    assert params == (1, 2)


def test_inlinks_pipeline_parks_unknown_without_persisting_result(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.models import NotabilityLevel

    captured_records: list[list[object]] = []
    flushed: list[int] = []
    writes: list[list[object]] = []
    deletes: list[list[str]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured_records.append(list(records))
            return len(records)

        async def flush(self):
            flushed.append(1)
            return 0

    class FakeCache:
        item_trace = FakeTrace()

        async def upsert_inlinks_many(self, updates):
            writes.append(list(updates))
            return [(update.qid, 1) for update in updates]

        async def delete_inlinks_many(self, qids):
            deletes.append(list(qids))
            return None

    async def fake_wait_or_tick(self, event, seconds):
        self._stop.set()
        return False

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "time", lambda: 1000.0)
    monkeypatch.setattr(inlinks_pipeline.InlinksPipeline, "_wait_or_tick", fake_wait_or_tick)

    async def fake_get_inlinks_n12_many(qids):
        return {"Q1": NotabilityLevel.UNKNOWN}

    monkeypatch.setattr(inlinks_pipeline, "_get_inlinks_n12_many", fake_get_inlinks_n12_many)

    pipeline = inlinks_pipeline.InlinksPipeline()
    pipeline.blackboard.evaluation_candidates = lambda **_kwargs: [
        SimpleNamespace(
            qid="Q42",
            inlinks=("Q1",),
            inlinks_count=3,
            evaluated_at=None,
        )
    ]

    stats = asyncio.run(pipeline.evaluator())

    assert stats is None
    assert [batch[0].event_type for batch in captured_records] == [
        "evaluation_attempted",
    ]
    assert writes == []
    assert deletes == []
    assert len(flushed) == 0


@pytest.mark.asyncio
async def test_inlinks_pass_traces_stage_work_and_unknown_evaluation(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.models import NotabilityLevel

    captured_records: list[list[object]] = []
    deleted_qids: list[list[str]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured_records.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeCursor:
        def __init__(self, rows):
            self._rows = rows

        async def fetchall(self):
            return list(self._rows)

    class FakeDB:
        async def execute(self, sql, params=None):
            return FakeCursor([(42, 0, 0, 0, None)])

    class FakeCache:
        item_trace = FakeTrace()

        async def initialize(self):
            return None

        @asynccontextmanager
        async def _connect(self):
            yield FakeDB()

        async def upsert_inlinks_many(self, updates):
            return [(update.qid, 1) for update in updates]

        async def delete_inlinks_many(self, qids):
            deleted_qids.append(list(qids))
            return len(qids)

    class FakeSource:
        async def count_inlinks(self, qids):
            return {"Q42": 3}, {}

        async def get_contexts(self, qids):
            return {"Q42": {"inlinks": ["Q1"], "truncated": False}}

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_SOURCE", FakeSource())
    monkeypatch.setattr(inlinks_pipeline, "time", lambda: 1000.0)

    async def fake_get_inlinks_n12_many(qids):
        return {"Q1": NotabilityLevel.UNKNOWN}

    monkeypatch.setattr(inlinks_pipeline, "_get_inlinks_n12_many", fake_get_inlinks_n12_many)

    processed = await inlinks_pipeline.run_inlinks_pass()

    assert processed == 1
    assert [batch[0].event_type for batch in captured_records] == [
        "interest_started",
        "count_work_claimed",
        "count_fetched",
        "work_claimed",
        "graph_fetched",
        "evaluation_attempted",
    ]
    start_record = captured_records[0][0]
    assert start_record.details == {
        "interest_type": "inlinks",
        "source": "interest",
        "prior_inlinks_count": 0,
        "prior_n3_inlinks": 0,
        "prior_n3_inlinks_label": "none",
    }
    assert captured_records[2][0].details is not None
    assert captured_records[2][0].details["count"] == 3
    assert captured_records[5][0].details is not None
    assert captured_records[5][0].details["loaded_inlinks_count"] == 1
    assert deleted_qids == [["Q42"]]


@pytest.mark.asyncio
async def test_inlinks_pass_marks_truncated_graph_unknown(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.models import NotabilityLevel

    captured_records: list[list[object]] = []
    writes: list[list[object]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured_records.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeCursor:
        def __init__(self, rows):
            self._rows = rows

        async def fetchall(self):
            return list(self._rows)

    class FakeDB:
        async def execute(self, sql, params=None):
            return FakeCursor([(42, 1, None, None, None)])

    class FakeCache:
        item_trace = FakeTrace()

        async def initialize(self):
            return None

        @asynccontextmanager
        async def _connect(self):
            yield FakeDB()

        async def upsert_inlinks_many(self, updates):
            writes.append(list(updates))
            return [(update.qid, 1) for update in updates]

        async def delete_inlinks_many(self, qids):
            raise AssertionError("a missing persisted result should not be deleted")

    class FakeSource:
        async def count_inlinks(self, qids):
            return {"Q42": 1}, {}

        async def get_contexts(self, qids):
            return {"Q42": {"inlinks": ["Q1"], "truncated": True}}

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_SOURCE", FakeSource())
    monkeypatch.setattr(inlinks_pipeline, "time", lambda: 1000.0)

    async def fake_get_inlinks_n12_many(qids):
        return {"Q1": NotabilityLevel.WEAK}

    monkeypatch.setattr(inlinks_pipeline, "_get_inlinks_n12_many", fake_get_inlinks_n12_many)

    processed = await inlinks_pipeline.run_inlinks_pass()

    assert processed == 1
    assert captured_records[-1][0].event_type == "evaluation_attempted"
    assert writes == []


@pytest.mark.asyncio
async def test_inlinks_pass_uses_unified_graph_queue_order(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.models import NotabilityLevel

    context_calls: list[list[str]] = []

    class FakeTrace:
        async def record_events(self, records):
            return len(records)

        async def flush(self):
            return 0

    class FakeCursor:
        def __init__(self, rows):
            self._rows = rows

        async def fetchall(self):
            return list(self._rows)

    class FakeDB:
        async def execute(self, sql, params=None):
            return FakeCursor([(2000, 0, None, None, None), (3, 0, None, None, None)])

    class FakeCache:
        item_trace = FakeTrace()

        async def initialize(self):
            return None

        @asynccontextmanager
        async def _connect(self):
            yield FakeDB()

        async def upsert_inlinks_many(self, updates):
            return [(update.qid, 1) for update in updates]

    class FakeSource:
        async def count_inlinks(self, qids):
            return {"Q2000": 1201, "Q3": 3}, {}

        async def get_contexts(self, qids):
            context_calls.append(list(qids))
            return {qid: {"inlinks": ["Q1"], "truncated": False} for qid in qids}

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_SOURCE", FakeSource())
    monkeypatch.setattr(inlinks_pipeline, "time", lambda: 1000.0)

    async def fake_get_inlinks_n12_many(qids):
        return {"Q1": NotabilityLevel.UNKNOWN}

    monkeypatch.setattr(inlinks_pipeline, "_get_inlinks_n12_many", fake_get_inlinks_n12_many)

    processed = await inlinks_pipeline.run_inlinks_pass()

    assert processed == 1
    assert context_calls == [["Q3"]]


@pytest.mark.asyncio
async def test_inlinks_graph_fetcher_updates_counts_from_graph(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.models import NotabilityLevel

    captured_records: list[list[object]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured_records.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeSource:
        async def get_contexts(self, qids):
            return {
                "Q1": {"inlinks": ["Q9", "Q8"]},
                "Q2": {"inlinks": []},
            }

    class FakeCache:
        item_trace = FakeTrace()

        async def upsert_inlinks_many(self, updates):
            return [(update.qid, int(update.n3_inlinks)) for update in updates]

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_SOURCE", FakeSource())
    monkeypatch.setattr(inlinks_pipeline, "time", lambda: 1000.0)

    pipeline = inlinks_pipeline.InlinksPipeline()
    pipeline.blackboard.apply_interest(["Q1", "Q2"], observed_at=100)
    pipeline.blackboard.record_count("Q1", 1, observed_at=101)
    pipeline.blackboard.record_count("Q2", 5, observed_at=101)

    changed, refreshed, calls, empty_qids = await inlinks_pipeline._fetch_graph_candidates(
        pipeline,
        ["Q1", "Q2"],
    )

    assert changed is True
    assert refreshed == 2
    assert calls == 1
    assert empty_qids == ["Q2"]
    assert pipeline.blackboard.snapshot()["Q1"].inlinks_count == 2
    assert pipeline.blackboard.snapshot()["Q1"].graph_fetched_at == 1000
    assert pipeline.blackboard.snapshot()["Q2"].inlinks_count == 0
    assert pipeline.blackboard.snapshot()["Q2"].n3_inlinks == NotabilityLevel.NONE
    assert [batch[0].event_type for batch in captured_records] == [
        "work_claimed",
        "results_written",
        "graph_fetched",
        "graph_fetched",
    ]
    assert captured_records[2][0].details == {
        "graph_size": 2,
        "inlinks": ["Q9", "Q8"],
    }
    assert captured_records[3][0].details == {
        "graph_size": 0,
        "empty_graph": True,
    }


@pytest.mark.asyncio
async def test_inlinks_graph_fetcher_preserves_count_when_truncated(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.models import NotabilityLevel

    captured_records: list[list[object]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured_records.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeSource:
        async def get_contexts(self, qids):
            return {
                "Q1": {"inlinks": [f"Q{i}" for i in range(1000)], "truncated": True},
            }

    class FakeCache:
        item_trace = FakeTrace()

        async def upsert_inlinks_many(self, updates):
            return [(update.qid, int(update.n3_inlinks)) for update in updates]

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_SOURCE", FakeSource())
    monkeypatch.setattr(inlinks_pipeline, "time", lambda: 1000.0)

    pipeline = inlinks_pipeline.InlinksPipeline()
    pipeline.blackboard.apply_interest(["Q1"], observed_at=100)
    pipeline.blackboard.record_count("Q1", 3803986, observed_at=101)

    changed, refreshed, calls, empty_qids = await inlinks_pipeline._fetch_graph_candidates(
        pipeline,
        ["Q1"],
    )

    assert changed is True
    assert refreshed == 1
    assert calls == 1
    assert empty_qids == []
    snapshot = pipeline.blackboard.snapshot()["Q1"]
    assert snapshot.inlinks_count == 3803986
    assert snapshot.graph_fetched_at == 1000
    assert snapshot.graph_truncated is True
    assert snapshot.n3_inlinks is None
    assert [batch[0].event_type for batch in captured_records] == [
        "work_claimed",
        "graph_fetched",
    ]
    assert captured_records[1][0].details == {"graph_size": 1000}


@pytest.mark.asyncio
async def test_inlinks_pass_emits_results_written_for_zero_count(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline

    captured_records: list[list[object]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured_records.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeCursor:
        def __init__(self, rows):
            self._rows = rows

        async def fetchall(self):
            return list(self._rows)

    class FakeDB:
        async def execute(self, sql, params=None):
            return FakeCursor([(42, 0, None, None, None)])

    class FakeCache:
        item_trace = FakeTrace()

        async def initialize(self):
            return None

        @asynccontextmanager
        async def _connect(self):
            yield FakeDB()

        async def upsert_inlinks_many(self, updates):
            return [(update.qid, 1) for update in updates]

    class FakeSource:
        async def count_inlinks(self, qids):
            return {"Q42": 0}, {}

        async def get_contexts(self, qids):
            raise AssertionError("zero-count items should not fetch inlinks")

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_SOURCE", FakeSource())
    monkeypatch.setattr(inlinks_pipeline, "time", lambda: 1000.0)

    async def fake_get_inlinks_n12_many(qids):
        return {}

    monkeypatch.setattr(inlinks_pipeline, "_get_inlinks_n12_many", fake_get_inlinks_n12_many)

    processed = await inlinks_pipeline.run_inlinks_pass()

    assert processed == 1
    assert [batch[0].event_type for batch in captured_records] == [
        "interest_started",
        "count_work_claimed",
        "results_written",
    ]
    result_record = captured_records[-1][0]
    assert result_record.details is not None
    assert result_record.details["n3_inlinks_label"] == "none"
    assert result_record.details["inlinks_count"] == 0


@pytest.mark.asyncio
async def test_inlinks_pass_marks_count_threshold_strong_without_graph_fetch(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.models import NotabilityLevel

    captured_records: list[list[object]] = []
    captured_updates: list[object] = []

    class FakeTrace:
        async def record_events(self, records):
            captured_records.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeCursor:
        def __init__(self, rows):
            self._rows = rows

        async def fetchall(self):
            return list(self._rows)

    class FakeDB:
        async def execute(self, sql, params=None):
            return FakeCursor([(42, 0, None, None, None)])

    class FakeCache:
        item_trace = FakeTrace()

        async def initialize(self):
            return None

        @asynccontextmanager
        async def _connect(self):
            yield FakeDB()

        async def upsert_inlinks_many(self, updates):
            captured_updates.extend(updates)
            return [(update.qid, int(update.n3_inlinks)) for update in updates]

    class FakeSource:
        async def count_inlinks(self, qids):
            return {"Q42": 100}, {}

        async def get_contexts(self, qids):
            raise AssertionError("threshold strong items should not fetch graphs")

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_SOURCE", FakeSource())
    monkeypatch.setattr(inlinks_pipeline, "time", lambda: 1000.0)

    async def fake_get_inlinks_n12_many(qids):
        return {}

    monkeypatch.setattr(inlinks_pipeline, "_get_inlinks_n12_many", fake_get_inlinks_n12_many)

    processed = await inlinks_pipeline.run_inlinks_pass()

    assert processed == 1
    assert [batch[0].event_type for batch in captured_records] == [
        "interest_started",
        "count_work_claimed",
        "results_written",
        "count_fetched",
    ]
    assert captured_updates and captured_updates[0].qid == "Q42"
    assert captured_updates[0].n3_inlinks == NotabilityLevel.STRONG
    assert captured_updates[0].inlinks_count == 100
    assert captured_records[-1][0].details == {
        "count": 100,
    }
    assert captured_records[-2][0].details == {
        "n3_inlinks": int(NotabilityLevel.STRONG),
        "n3_inlinks_label": "strong",
        "inlinks_count": 100,
        "inlinks_last_evaluated": 1000,
        "strong_count_threshold": 100,
    }


@pytest.mark.asyncio
async def test_inlinks_interest_publisher_marks_inlinks_interest(monkeypatch):
    from wd_notability.inlinks import pipeline as inlinks_pipeline

    recorded: list[dict[str, object]] = []
    trace_records: list[list[object]] = []
    change_loaders: list[object] = []

    class FakeSession:
        async def replace(self, qids):
            recorded.append({"replace": list(qids)})

        async def clear(self):
            recorded.append({"clear": True})

        async def close(self):
            recorded.append({"session_closed": True})

    class FakeManager:
        def create_session(self, *, notification_key=None):
            recorded.append({"notification_key": notification_key})
            return FakeSession()

        async def wait_for_session_updates(self, timeout):
            pipeline._stop.set()
            return None

        async def close(self):
            recorded.append({"manager_closed": True})

    class FakeInterest:
        async def create_interest_manager(self, **kwargs):
            change_loaders.append(kwargs.pop("change_loader", None))
            recorded.append(dict(kwargs))
            return FakeManager()

    class FakeCache:
        class FakeTrace:
            async def record_events(self, records):
                trace_records.append(list(records))
                return len(records)

            async def flush(self):
                return 0

        interest = FakeInterest()
        item_trace = FakeTrace()

    pipeline = inlinks_pipeline.InlinksPipeline()
    pipeline.blackboard.interest_candidates = lambda **_kwargs: ["Q1", "Q2"]  # type: ignore[assignment]
    pipeline.blackboard.apply_interest(["Q1", "Q2"], observed_at=100)
    pipeline.blackboard.record_graph("Q1", ["Q2"], observed_at=101)

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())

    await pipeline.interest_publisher()

    assert recorded == [
        {
            "worker_id": "inlinks",
            "priority": 1,
            "wants_content": True,
            "wants_inlinks": False,
        },
        {"notification_key": "Q1"},
        {"replace": ["Q2"]},
        {"session_closed": True},
        {"manager_closed": True},
    ]
    assert len(trace_records) == 1
    assert change_loaders == [inlinks_pipeline._get_inlinks_n12_many]
    assert [record.event_type for record in trace_records[0]] == [
        "interest_published",
    ]
    assert [record.qid for record in trace_records[0]] == ["Q1"]
    assert trace_records[0][0].details == {
        "published_qid_count": 1,
        "published_qids": ["Q2"],
    }


@pytest.mark.asyncio
async def test_inlinks_db_operation_retries_deadlock_then_succeeds(monkeypatch):
    import pymysql

    from wd_notability.inlinks import pipeline as inlinks_pipeline

    attempts = 0

    async def flaky_write():
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise pymysql.OperationalError(
                1213, "Deadlock found when trying to get lock")
        return "written"

    monkeypatch.setattr(
        inlinks_pipeline, "INLINKS_DB_RETRY_DELAYS_SECONDS", (0.0, 0.0))
    pipeline = inlinks_pipeline.InlinksPipeline()

    written, result = await pipeline._run_db_operation(
        "evaluation_write",
        flaky_write,
        qid_count=87,
        replay_safe=True,
    )

    assert written is True
    assert result == "written"
    assert attempts == 3
    assert pipeline._db_failure_counts == {}


@pytest.mark.asyncio
async def test_inlinks_db_operation_drops_exhausted_write(monkeypatch, caplog):
    import pymysql

    from wd_notability.inlinks import pipeline as inlinks_pipeline

    attempts = 0

    async def deadlocked_write():
        nonlocal attempts
        attempts += 1
        raise pymysql.OperationalError(
            1213, "Deadlock found when trying to get lock")

    monkeypatch.setattr(inlinks_pipeline, "INLINKS_DB_ATTEMPTS", 2)
    monkeypatch.setattr(
        inlinks_pipeline, "INLINKS_DB_RETRY_DELAYS_SECONDS", (0.0,))
    monkeypatch.setattr(
        inlinks_pipeline, "INLINKS_DB_FAILURE_MAX_COOLDOWN_SECONDS", 0.0)
    pipeline = inlinks_pipeline.InlinksPipeline()

    with caplog.at_level("ERROR"):
        written, result = await pipeline._run_db_operation(
            "evaluation_write",
            deadlocked_write,
            qid_count=87,
            replay_safe=True,
        )

    assert written is False
    assert result is None
    assert attempts == 2
    assert pipeline._db_failure_counts == {"evaluation_write": 1}
    assert any(
        "operation=evaluation_write qids=87 attempts=2 error_code=1213"
        in record.message
        for record in caplog.records
    )


@pytest.mark.asyncio
async def test_inlinks_db_operation_does_not_replay_ambiguous_append(monkeypatch):
    import pymysql

    from wd_notability.inlinks import pipeline as inlinks_pipeline

    attempts = 0

    async def ambiguous_write():
        nonlocal attempts
        attempts += 1
        raise pymysql.OperationalError(2013, "Lost connection during query")

    monkeypatch.setattr(
        inlinks_pipeline, "INLINKS_DB_FAILURE_MAX_COOLDOWN_SECONDS", 0.0)
    pipeline = inlinks_pipeline.InlinksPipeline()

    written, _ = await pipeline._run_db_operation(
        "trace_append",
        ambiguous_write,
        qid_count=1,
        replay_safe=False,
    )

    assert written is False
    assert attempts == 1


@pytest.mark.asyncio
async def test_inlinks_evaluator_drops_failed_write_without_exiting(monkeypatch, caplog):
    import pymysql

    from wd_notability.inlinks import pipeline as inlinks_pipeline
    from wd_notability.models import NotabilityLevel

    trace_records: list[list[object]] = []

    class FakeTrace:
        async def record_events(self, records):
            trace_records.append(list(records))
            return len(records)

    class FakeCache:
        item_trace = FakeTrace()

        async def upsert_inlinks_many(self, updates):
            raise pymysql.OperationalError(
                1213, "Deadlock found when trying to get lock")

    source_qid = "Q1"  # Universe.
    target_qid = "Q42"  # Douglas Adams.

    async def fake_get_inlinks_n12_many(qids):
        return {source_qid: NotabilityLevel.WEAK}

    pipeline = inlinks_pipeline.InlinksPipeline()
    pipeline.blackboard.evaluation_candidates = lambda **_kwargs: [
        SimpleNamespace(
            qid=target_qid,
            inlinks=(source_qid,),
            inlinks_count=3,
            evaluated_at=None,
        )
    ]

    async def fake_wait_or_tick(event, seconds):
        pipeline._stop.set()
        return False, 0

    monkeypatch.setattr(inlinks_pipeline, "cache", FakeCache())
    monkeypatch.setattr(
        inlinks_pipeline, "_get_inlinks_n12_many", fake_get_inlinks_n12_many)
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_DB_ATTEMPTS", 1)
    monkeypatch.setattr(
        inlinks_pipeline, "INLINKS_DB_FAILURE_MAX_COOLDOWN_SECONDS", 0.0)
    monkeypatch.setattr(pipeline, "_wait_or_tick", fake_wait_or_tick)

    with caplog.at_level("ERROR"):
        await pipeline.evaluator()

    assert pipeline.stats.evaluated == 0
    assert [[record.event_type for record in batch] for batch in trace_records] == [
        ["evaluation_attempted"],
    ]
    assert any(
        "Inlinks DB operation dropped: operation=evaluation_write"
        in record.message
        for record in caplog.records
    )


@pytest.mark.asyncio
async def test_inlinks_interest_read_failure_preserves_blackboard(monkeypatch):
    import pymysql

    from wd_notability.inlinks import pipeline as inlinks_pipeline

    pipeline = inlinks_pipeline.InlinksPipeline()
    universe_qid = "Q1"  # Universe.
    pipeline.blackboard.apply_interest([universe_qid], observed_at=100)

    async def failed_read():
        pipeline._stop.set()
        raise pymysql.OperationalError(2006, "Server has gone away")

    monkeypatch.setattr(
        inlinks_pipeline, "_list_interest_inlinks_rows", failed_read)
    monkeypatch.setattr(inlinks_pipeline, "INLINKS_DB_ATTEMPTS", 1)
    monkeypatch.setattr(
        inlinks_pipeline, "INLINKS_DB_FAILURE_MAX_COOLDOWN_SECONDS", 0.0)

    await pipeline.interest_fetcher()

    assert list(pipeline.blackboard.snapshot()) == [universe_qid]


@pytest.mark.asyncio
async def test_inlinks_pipeline_cancels_siblings_when_stage_exits():
    from wd_notability.inlinks import pipeline as inlinks_pipeline

    pipeline = inlinks_pipeline.InlinksPipeline()
    siblings_started = asyncio.Event()
    cancelled: list[str] = []

    async def waiting_stage():
        siblings_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append("cancelled")

    async def failing_stage():
        await siblings_started.wait()
        raise RuntimeError("unexpected evaluator failure")

    pipeline.interest_fetcher = waiting_stage  # type: ignore[method-assign]
    pipeline.counts_fetcher = waiting_stage  # type: ignore[method-assign]
    pipeline.graph_fetcher = waiting_stage  # type: ignore[method-assign]
    pipeline.evaluator = failing_stage  # type: ignore[method-assign]
    pipeline.interest_publisher = waiting_stage  # type: ignore[method-assign]

    with pytest.raises(ExceptionGroup):
        await pipeline.run()

    assert len(cancelled) == 4


@pytest.mark.asyncio
async def test_inlinks_pipeline_sleep_propagates_cancellation():
    from wd_notability.inlinks import pipeline as inlinks_pipeline

    pipeline = inlinks_pipeline.InlinksPipeline()
    sleeping = asyncio.create_task(pipeline._sleep_or_stop(60.0))
    await asyncio.sleep(0)

    sleeping.cancel()

    with pytest.raises(asyncio.CancelledError):
        await sleeping
    assert sleeping.cancelled() is True


@pytest.mark.asyncio
@pytest.mark.parametrize("sources", [["L123"], ["Q1", "L123"], ["Q1", "P31"]])  # universe, instance of
async def test_direct_source_settles_inlinks_without_content_interest(monkeypatch, sources):
    from unittest.mock import AsyncMock
    from wd_notability.inlinks import pipeline
    from wd_notability.models import NotabilityLevel

    target = "Q2"  # Earth
    worker = pipeline.InlinksPipeline()
    board = worker.blackboard
    board.apply_interest([target])
    board.record_count(target, len(sources))
    board.record_graph(target, sources)
    assert board.all_inlinks() == []

    async def once(*args):
        worker._stop.set()

    cache = AsyncMock()
    read = AsyncMock(side_effect=AssertionError("unexpected N12 lookup"))
    monkeypatch.setattr(pipeline, "cache", cache)
    monkeypatch.setattr(pipeline, "_get_inlinks_n12_many", read)
    monkeypatch.setattr(worker, "_wait_or_tick", once)
    await worker.evaluator()
    read.assert_not_awaited()
    [update] = cache.upsert_inlinks_many.await_args.args[0]
    assert update.n3_inlinks == NotabilityLevel.STRONG
    assert update.inlinks_count == len(sources)

    assert board.record_graph(target, ["Q1"])  # universe
    assert board.all_inlinks() == ["Q1"]  # universe
    board.record_count(target, 1)
    worker._stop.clear()
    monkeypatch.setattr(pipeline, "INLINKS_EVALUATION_REFRESH_SECONDS", 0)
    read.side_effect = None
    read.return_value = {"Q1": NotabilityLevel.NONE}  # universe (mock level)
    await worker.evaluator()
    read.assert_awaited_once_with(["Q1"])  # universe
    [refreshed] = cache.upsert_inlinks_many.await_args.args[0]
    assert refreshed.n3_inlinks == NotabilityLevel.NONE
