from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import pytest

from wd_notability.content import worker as content_worker
from wd_notability.item_trace import ItemTraceRecord, ItemTraceStore
from wd_notability.models import NotabilityLevel


class _DummyWriteGuard:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeTraceCacheBase:
    _backend_name = "mariadb"

    async def initialize(self) -> None:
        return None

    def _parse_qid(self, qid):
        if isinstance(qid, int):
            return qid
        if isinstance(qid, str) and qid.upper().startswith("Q") and qid[1:].isdigit():
            return int(qid[1:])
        return None

    def _chunked(self, values, size=500):
        return [list(values[index:index + size]) for index in range(0, len(values), size)]

    def _write_guard(self):
        return _DummyWriteGuard()

    def _warn_slow_write(self, operation, started, *, row_count=None):
        return None

    def _as_uint32(self, value, field_name):
        return int(value)


@pytest.mark.asyncio
async def test_item_trace_store_batches_and_lists_events(monkeypatch):
    cache = _FakeTraceCacheBase()
    store = ItemTraceStore(cache)  # type: ignore[arg-type]
    store.enabled = True

    written: list[list[tuple[int, int, str, str, str | None, str]]] = []
    pruned: list[int] = []

    async def fake_write_rows(rows):
        written.append(list(rows))
        return len(rows)

    async def fake_maybe_prune():
        pruned.append(1)
        return 0

    monkeypatch.setattr(store, "_write_rows", fake_write_rows)
    monkeypatch.setattr(store, "_maybe_prune", fake_maybe_prune)

    accepted = await store.record_events(
        [
            ItemTraceRecord(
                qid="Q42",
                event_type="interest_started",
                worker_name="content",
                batch_id="batch-1",
                details={"interest_type": "content"},
            ),
            ItemTraceRecord(
                qid="Q42",
                event_type="results_written",
                worker_name="content",
                batch_id="batch-1",
                details={"changed_rows": 1},
            ),
        ]
    )
    assert accepted == 2
    assert written == []

    flushed = await store.flush()
    assert flushed == 2
    assert len(written) == 1
    assert written[0][0][2] == "interest_started"
    assert written[0][1][2] == "results_written"
    assert pruned == [1]
    await store.close()

    class FakeCursor:
        def __init__(self, rows):
            self._rows = rows

        async def fetchall(self):
            return list(self._rows)

    db = None

    class FakeDB:
        def __init__(self):
            self.executed_sql: list[str] = []

        async def execute(self, sql, params=None):
            self.executed_sql.append(sql)
            return FakeCursor(
                [
                    (datetime(2026, 7, 20, 3, 49, 8, 123456, tzinfo=UTC), 42, "interest_started", "content", "batch-1", '{"interest_type":"content"}'),
                    (datetime(2026, 7, 20, 3, 49, 9, 654321, tzinfo=UTC), 42, "results_written", "content", "batch-1", '{"changed_rows":1}'),
                ]
            )

    @asynccontextmanager
    async def fake_connect():
        nonlocal db
        db = FakeDB()
        yield db

    store.cache._connect = fake_connect  # type: ignore[attr-defined]
    rows = await store.list_events(qid="Q42")
    assert db is not None
    assert any("ORDER BY ts DESC" in sql for sql in db.executed_sql)
    assert [row["event_type"] for row in rows] == ["interest_started", "results_written"]
    assert rows[0]["timestamp"] == "2026-07-20T03:49:08.123456Z"
    assert rows[1]["timestamp"] == "2026-07-20T03:49:09.654321Z"
    assert rows[0]["details"]["interest_type"] == "content"
    assert rows[1]["details"]["changed_rows"] == 1


@pytest.mark.asyncio
async def test_item_trace_store_flush_and_close_prune_when_due(monkeypatch):
    cache = _FakeTraceCacheBase()
    store = ItemTraceStore(cache)  # type: ignore[arg-type]
    store.enabled = True

    written: list[list[tuple[int, int, str, str, str | None, str]]] = []
    pruned: list[int] = []

    async def fake_write_rows(rows):
        written.append(list(rows))
        return len(rows)

    async def fake_maybe_prune():
        pruned.append(1)
        return 0

    monkeypatch.setattr(store, "_write_rows", fake_write_rows)
    monkeypatch.setattr(store, "_maybe_prune", fake_maybe_prune)

    accepted = await store.record_events(
        [
            ItemTraceRecord(
                qid="Q42",
                event_type="interest_started",
                worker_name="content",
                batch_id="batch-1",
                details={"interest_type": "content"},
            )
        ]
    )
    assert accepted == 1

    flushed = await store.flush()
    assert flushed == 1
    await store.close()

    assert len(written) == 1
    assert pruned == [1, 1]


@pytest.mark.asyncio
async def test_item_trace_store_drops_failed_batch_and_writer_continues(monkeypatch, caplog):
    cache = _FakeTraceCacheBase()
    store = ItemTraceStore(cache)  # type: ignore[arg-type]
    store.enabled = True

    writes: list[list[tuple[int, int, str, str, str | None, str]]] = []

    async def fake_write_rows(rows):
        writes.append(list(rows))
        if len(writes) == 1:
            raise RuntimeError("database unavailable")
        return len(rows)

    async def fake_maybe_prune():
        return 0

    monkeypatch.setattr(store, "_write_rows", fake_write_rows)
    monkeypatch.setattr(store, "_maybe_prune", fake_maybe_prune)

    await store.record_event(
        ItemTraceRecord(
            qid="Q42",
            event_type="interest_started",
            worker_name="content",
        )
    )
    with pytest.raises(RuntimeError, match="database unavailable"):
        await store.flush()

    await store.record_event(
        ItemTraceRecord(
            qid="Q43",
            event_type="interest_started",
            worker_name="content",
        )
    )
    assert await store.flush() == 1
    await store.close()

    assert len(writes) == 2
    assert writes[0][0][1] == 42
    assert writes[1][0][1] == 43
    assert "Item trace write failed; dropped 1 rows" in caplog.text


@pytest.mark.asyncio
async def test_item_trace_store_close_completes_after_write_failure(monkeypatch):
    cache = _FakeTraceCacheBase()
    store = ItemTraceStore(cache)  # type: ignore[arg-type]
    store.enabled = True

    async def fake_write_rows(rows):
        raise RuntimeError("database unavailable")

    async def fake_maybe_prune():
        return 0

    monkeypatch.setattr(store, "_write_rows", fake_write_rows)
    monkeypatch.setattr(store, "_maybe_prune", fake_maybe_prune)

    await store.record_event(
        ItemTraceRecord(
            qid="Q42",
            event_type="interest_started",
            worker_name="content",
        )
    )
    await asyncio.wait_for(store.close(), timeout=0.5)

    assert store._task is None


@pytest.mark.asyncio
async def test_item_trace_store_flush_has_bounded_wait(monkeypatch):
    cache = _FakeTraceCacheBase()
    store = ItemTraceStore(cache)  # type: ignore[arg-type]
    store.enabled = True
    release_write = asyncio.Event()

    async def fake_write_rows(rows):
        await release_write.wait()
        return len(rows)

    async def fake_maybe_prune():
        return 0

    monkeypatch.setattr(store, "_write_rows", fake_write_rows)
    monkeypatch.setattr(store, "_maybe_prune", fake_maybe_prune)
    monkeypatch.setattr(
        "wd_notability.item_trace.DEFAULT_ITEM_TRACE_FLUSH_WAIT_TIMEOUT_SECONDS",
        0.01,
    )

    await store.record_event(
        ItemTraceRecord(
            qid="Q42",
            event_type="interest_started",
            worker_name="content",
        )
    )
    with pytest.raises(TimeoutError):
        await store.flush()

    release_write.set()
    await asyncio.wait_for(store.close(), timeout=0.5)


@pytest.mark.asyncio
async def test_item_trace_store_prune_loop_runs_out_of_band(monkeypatch):
    cache = _FakeTraceCacheBase()
    store = ItemTraceStore(cache)  # type: ignore[arg-type]
    store.enabled = True

    pruned: list[int] = []

    async def fake_sleep(seconds):
        return None

    async def fake_maybe_prune():
        pruned.append(1)
        raise asyncio.CancelledError

    monkeypatch.setattr("wd_notability.item_trace.asyncio.sleep", fake_sleep)
    monkeypatch.setattr(store, "_maybe_prune", fake_maybe_prune)

    with pytest.raises(asyncio.CancelledError):
        await store._prune_loop()

    assert pruned == [1]


@pytest.mark.asyncio
async def test_item_trace_store_prunes_only_a_few_batches_per_cycle(monkeypatch):
    cache = _FakeTraceCacheBase()
    store = ItemTraceStore(cache)  # type: ignore[arg-type]
    store.enabled = True

    executed_sql: list[str] = []
    commit_calls = 0

    class FakeCursor:
        rowcount = 1000

    class FakeDB:
        async def execute(self, sql, params=None):
            executed_sql.append(sql)
            return FakeCursor()

        async def commit(self):
            nonlocal commit_calls
            commit_calls += 1

    @asynccontextmanager
    async def fake_connect():
        yield FakeDB()

    monkeypatch.setattr("wd_notability.item_trace.time.monotonic", lambda: 1000.0)
    monkeypatch.setattr(store, "_last_pruned_at", 0.0)
    monkeypatch.setattr("wd_notability.item_trace.DEFAULT_ITEM_TRACE_PRUNE_MAX_BATCHES", 3)
    monkeypatch.setattr(store.cache, "_connect", fake_connect, raising=False)  # type: ignore[attr-defined]

    deleted = await store._maybe_prune()

    assert deleted == 3000
    assert len(executed_sql) == 3
    assert "DELETE FROM item_trace_events" in executed_sql[0]
    assert commit_calls == 3


@pytest.mark.asyncio
async def test_persist_content_chunk_records_results_written(monkeypatch):
    captured: list[list[ItemTraceRecord]] = []

    class FakeTrace:
        async def record_events(self, records):
            captured.append(list(records))
            return len(records)

        async def flush(self):
            return 0

    class FakeCache:
        item_trace = FakeTrace()

    async def fake_upsert_content_updates(updates):
        return [("Q42", 1)]

    async def fake_debug_verify_completed_content_batch(qids):
        return None

    monkeypatch.setattr(content_worker, "CACHE", FakeCache())
    monkeypatch.setattr(content_worker, "upsert_content_updates", fake_upsert_content_updates)
    monkeypatch.setattr(content_worker, "_debug_verify_completed_content_batch", fake_debug_verify_completed_content_batch)

    update = content_worker.ContentUpdate(
        qid="Q42",
        is_redirect=False,
        has_claims_count=1,
        has_sitelinks_count=1,
        is_deleted=False,
        n1=NotabilityLevel.NONE,
        n2a=NotabilityLevel.NONE,
        n2b=NotabilityLevel.NONE,
        content_last_revid=123,
        redirect_target=None,
    )

    changed = await content_worker._persist_content_chunk([update], {"upsert": 0.0}, batch_id="batch-1")

    assert changed == [("Q42", 1)]
    assert len(captured) == 1
    assert len(captured[0]) == 1
    record = captured[0][0]
    assert record.worker_name == "content"
    assert record.batch_id == "batch-1"
    assert record.qid == "Q42"
    assert record.event_type == "results_written"
    assert record.details is not None
    assert record.details["changed_rows"] == 1
    assert record.details["content_last_revid"] == 123
    assert "updates" not in record.details
