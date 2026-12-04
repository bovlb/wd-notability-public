from __future__ import annotations

import asyncio

import pytest

from wd_notability.creations import CreationMetadata
from wd_notability.metadata import read as recent_changes_read
from wd_notability.metadata import worker as recent_changes_worker


@pytest.fixture(autouse=True)
def run_fake_replica_work_inline(monkeypatch):
    async def fake_to_thread(function, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr(
        recent_changes_worker._recent_changes_mod.asyncio,
        "to_thread",
        fake_to_thread,
    )


@pytest.mark.asyncio
async def test_recent_changes_scan_pass_traces_writes(monkeypatch):
    captured: list = []

    class FakeTrace:
        async def record_events(self, records):
            captured.extend(records)
            return len(records)

    class FakeCache:
        item_trace = FakeTrace()

        async def update_recent_changes_last_revids(self, qids):
            return len(qids)

        async def upsert_creation_metadata_many(self, rows):
            return len(rows)

    class FakeReplicaSource:
        def fetch_recent_changes(self, *, start_epoch, start_rc_id=0, limit=1000, audit_call_id=None):
            return (
                [
                    {
                        "title": "Q42",
                        "creator_actor_id": 7,
                        "this_oldid": 111,
                        "revid": 111,
                        "old_revid": 110,
                        "rc_source": "edit",
                        "timestamp": "20260718000000",
                    },
                    {
                        "title": "Q99",
                        "creator_actor_id": 8,
                        "this_oldid": 222,
                        "revid": 222,
                        "old_revid": 0,
                        "rc_source": "edit",
                        "timestamp": "20260718000100",
                    },
                ],
                (1_784_398_800.0, 2),
            )

    monkeypatch.setattr(recent_changes_worker, "CACHE", FakeCache())
    monkeypatch.setattr(recent_changes_worker, "_RECENT_CHANGES_REPLICA", FakeReplicaSource())

    updated, creation_updated, _cursor = await recent_changes_worker._run_recent_changes_scan_pass(0)

    assert updated == 2
    assert creation_updated == 1
    assert [record.event_type for record in captured] == [
        "recent_changes_written",
        "recent_changes_written",
        "creation_metadata_written",
    ]
    assert all(record.details["committed"] is True for record in captured)
    assert captured[0].details["recent_changes_last_revid"] == 111
    assert captured[2].details["source"] == "recent_changes_scan"


def test_advance_recent_changes_scan_cursor_never_clamps_to_a_rewind_window():
    start_epoch, start_rc_id = recent_changes_worker._advance_recent_changes_scan_cursor(
        latest_seen=100.0,
        latest_rc_id=42,
        current_start_epoch=95.0,
    )

    assert start_epoch == 95.0
    assert start_rc_id == 0


def test_fetch_current_cursor_uses_replica_high_water_mark(monkeypatch):
    events: list[dict[str, object]] = []

    class FakeCursor:
        def execute(self, sql):
            assert "ORDER BY rc_timestamp DESC, rc_id DESC" in sql

        def fetchone(self):
            return "20261010123456", 789

    class FakeConnection:
        def cursor(self):
            return FakeCursor()

        def close(self):
            return None

    source = recent_changes_read.RecentChangesReplicaSource()
    source._config = type("Config", (), {"enabled": True})()
    monkeypatch.setattr(source, "_connect_replica", lambda: FakeConnection())
    monkeypatch.setattr(recent_changes_read, "emit_sql_event", lambda **event: events.append(event))

    cursor_timestamp, cursor_id = source.fetch_current_cursor()

    assert recent_changes_read._format_replica_timestamp(cursor_timestamp) == "20261010123456"
    assert cursor_id == 789
    assert [event["event"] for event in events] == ["start", "finish"]
    assert all(event["extra"]["phase"] == "fetch_current_cursor" for event in events)


@pytest.mark.asyncio
async def test_initialize_recent_changes_state_persists_now_without_overwriting(monkeypatch):
    writes: list[tuple[object, str, str]] = []

    async def fake_set_if_missing(cache, key, value):
        writes.append((cache, key, value))

    async def fake_load():
        return 123.0, 0, 123.0

    monkeypatch.setattr(
        recent_changes_read.cache_state,
        "set_lookup_state_if_missing",
        fake_set_if_missing,
    )
    monkeypatch.setattr(recent_changes_read, "load_recent_changes_state", fake_load)

    state = await recent_changes_read.initialize_recent_changes_state(123.9, 456)

    assert state == (123.0, 0, 123.0)
    assert len(writes) == 1
    _, key, value = writes[0]
    assert key == recent_changes_read.RECENT_CHANGES_LOOKUP_STATE_KEY
    assert '"rc_timestamp": "19700101000203"' in value
    assert '"rc_id": 456' in value
    assert '"creation_timestamp": "19700101000203"' in value


@pytest.mark.asyncio
async def test_initialize_recent_changes_state_uses_replica_high_water_mark(monkeypatch):
    module = recent_changes_worker._recent_changes_mod
    initialized: list[tuple[float, int]] = []

    class FakeReplica:
        def fetch_current_cursor(self):
            return 321.0, 654

    async def fake_load():
        return None, None, None

    async def fake_initialize(cursor_timestamp, cursor_id):
        initialized.append((cursor_timestamp, cursor_id))
        return cursor_timestamp, cursor_id, cursor_timestamp

    async def fake_to_thread(function):
        return function()

    monkeypatch.setattr(module.rc_read, "load_recent_changes_state", fake_load)
    monkeypatch.setattr(module.rc_read, "initialize_recent_changes_state", fake_initialize)
    monkeypatch.setattr(module, "_RECENT_CHANGES_REPLICA", FakeReplica())
    monkeypatch.setattr(module.asyncio, "to_thread", fake_to_thread)

    state = await module._initialize_recent_changes_state()

    assert state == (321.0, 654, 321.0)
    assert initialized == [(321.0, 654)]


@pytest.mark.asyncio
async def test_scan_loop_resumes_old_durable_cursor_without_age_clamp(monkeypatch):
    module = recent_changes_worker._recent_changes_mod
    starts: list[tuple[float, int]] = []

    async def fake_initialize():
        return 100.0, 77, 90.0

    async def fake_scan(start_epoch, start_rc_id=0):
        starts.append((start_epoch, start_rc_id))
        raise asyncio.CancelledError

    monkeypatch.setattr(module, "_initialize_recent_changes_state", fake_initialize)
    monkeypatch.setattr(module, "_run_recent_changes_scan_pass", fake_scan)

    with pytest.raises(asyncio.CancelledError):
        await module._recent_changes_scan_loop(poll_seconds=0)

    assert starts == [(95.0, 0)]


@pytest.mark.asyncio
async def test_recent_changes_scan_pass_accepts_iso_timestamps(monkeypatch):
    captured: list = []

    class FakeTrace:
        async def record_events(self, records):
            captured.extend(records)
            return len(records)

    class FakeCache:
        item_trace = FakeTrace()

        async def update_recent_changes_last_revids(self, qids):
            return len(qids)

        async def upsert_creation_metadata_many(self, rows):
            return len(rows)

    class FakeReplicaSource:
        def fetch_recent_changes(self, *, start_epoch, start_rc_id=0, limit=1000, audit_call_id=None):
            return (
                [
                    {
                        "title": "Q123",
                        "creator_actor_id": 7,
                        "this_oldid": 111,
                        "revid": 111,
                        "old_revid": 0,
                        "rc_source": "mw.new",
                        "timestamp": "2026-08-18T00:00:00Z",
                    }
                ],
                (1_784_398_800.0, 2),
            )

    monkeypatch.setattr(recent_changes_worker, "CACHE", FakeCache())
    monkeypatch.setattr(recent_changes_worker, "_RECENT_CHANGES_REPLICA", FakeReplicaSource())

    updated, creation_updated, _cursor = await recent_changes_worker._run_recent_changes_scan_pass(0)

    assert updated == 1
    assert creation_updated == 1
    assert [record.event_type for record in captured] == [
        "recent_changes_written",
        "creation_metadata_written",
    ]


@pytest.mark.asyncio
async def test_upsert_creation_rows_can_skip_tracing(monkeypatch):
    captured: list = []

    class FakeTrace:
        async def record_events(self, records):
            captured.extend(records)
            return len(records)

    class FakeCache:
        item_trace = FakeTrace()

        async def upsert_creation_metadata_many(self, rows):
            return len(rows)

    rows = [
        CreationMetadata(
            qid="Q1",
            creation_time=1_700_000_000,
            creator_actor_id=7,
        )
    ]

    updated, creation_range = await recent_changes_worker._upsert_creation_rows(
        FakeCache(),
        rows,
        trace_source="revision_creation_backfill",
        emit_trace=False,
    )

    assert updated == 1
    assert creation_range == "2023-11-14T22:13:20Z..2023-11-14T22:13:20Z"
    assert captured == []
