from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("missing_ids", "actor_rows", "expected_updates"),
    [
        ([], [], []),
        ([105], [], []),
        ([105], [(105, "Creator")], [(105, "Creator")]),
    ],
)
async def test_actor_backfill_advances_after_each_page(
    monkeypatch, missing_ids, actor_rows, expected_updates
):
    from wd_notability.metadata import actors as actor_module

    cached_rows = []

    class FakeCache:
        async def scan_missing_actor_ids(self, *, after_actor_id, limit):
            assert (after_actor_id, limit) == (100, 2)
            return missing_ids, 110

        async def upsert_actor_many(self, rows):
            cached_rows.extend(rows)
            return len(rows)

    def fetch_actor_metadata_from_ids(actor_ids):
        assert actor_ids == [105]
        return actor_rows

    monkeypatch.setattr(actor_module, "CACHE", FakeCache())
    monkeypatch.setattr(actor_module.CREATIONS, "fetch_actor_metadata_from_ids", fetch_actor_metadata_from_ids)

    assert await actor_module._run_actor_backfill_pass(100, limit=2) == (len(expected_updates), 110)
    assert cached_rows == expected_updates


@pytest.mark.asyncio
@pytest.mark.parametrize("lookup_result", [RuntimeError("replica unavailable"), []])
async def test_actor_rename_pass_does_not_advance_cursor_after_lookup_failure(
    monkeypatch,
    lookup_result,
):
    from wd_notability.metadata import actors as actor_module

    saved_cursor: list[int] = []

    class FakeCreations:
        def fetch_actor_metadata_from_names(self, actor_names):
            assert actor_names == ["New name"]
            if isinstance(lookup_result, Exception):
                raise lookup_result
            return lookup_result

    class FakeCache:
        async def upsert_actor_many(self, actor_rows):
            raise AssertionError(f"unexpected actor rows: {actor_rows}")

    async def fake_save_cursor(cursor_id):
        saved_cursor.append(cursor_id)

    async def fake_to_thread(function, *args):
        return function(*args)

    monkeypatch.setattr(
        actor_module,
        "_fetch_actor_rename_rows",
        lambda _cursor_id, _limit: [(101, "Old name", "New name")],
    )
    monkeypatch.setattr(actor_module.asyncio, "to_thread", fake_to_thread)
    monkeypatch.setattr(actor_module, "CREATIONS", FakeCreations())
    monkeypatch.setattr(actor_module, "CACHE", FakeCache())
    monkeypatch.setattr(actor_module, "_save_actor_rename_state", fake_save_cursor)

    with pytest.raises(RuntimeError):
        await actor_module._run_actor_rename_pass(100)

    assert saved_cursor == []


@pytest.mark.asyncio
async def test_actor_rename_pass_advances_cursor_after_cache_write(monkeypatch):
    from wd_notability.metadata import actors as actor_module

    actor_row = SimpleNamespace(actor_id=7, actor_name="New name")
    saved_cursor: list[int] = []
    cached_rows: list[object] = []

    class FakeCreations:
        def fetch_actor_metadata_from_names(self, actor_names):
            assert actor_names == ["New name"]
            return [actor_row]

    class FakeCache:
        async def upsert_actor_many(self, actor_rows):
            cached_rows.extend(actor_rows)
            return len(actor_rows)

    async def fake_save_cursor(cursor_id):
        saved_cursor.append(cursor_id)

    async def fake_to_thread(function, *args):
        return function(*args)

    monkeypatch.setattr(
        actor_module,
        "_fetch_actor_rename_rows",
        lambda _cursor_id, _limit: [(101, "Old name", "New name")],
    )
    monkeypatch.setattr(actor_module.asyncio, "to_thread", fake_to_thread)
    monkeypatch.setattr(actor_module, "CREATIONS", FakeCreations())
    monkeypatch.setattr(actor_module, "CACHE", FakeCache())
    monkeypatch.setattr(actor_module, "_save_actor_rename_state", fake_save_cursor)

    assert await actor_module._run_actor_rename_pass(100) == (101, 1, True)
    assert cached_rows == [actor_row]
    assert saved_cursor == [101]


@pytest.mark.asyncio
async def test_recent_changes_queue_stats_excludes_historical_backfills(monkeypatch):
    from wd_notability.metadata import recent_changes as module

    async def fake_scan_queue_stats():
        return {"recent_changes": 12, "total": 12}

    async def fake_deletion_queue_stats():
        return {"deletion_backfill": 3, "total": 3}

    monkeypatch.setattr(module, "_scan_queue_stats", fake_scan_queue_stats)
    monkeypatch.setattr(module, "_deletion_queue_stats", fake_deletion_queue_stats)

    assert await module.queue_stats() == {
        "recent_changes": 12,
        "deletion_backfill": 3,
        "total": 15,
    }


def test_recent_changes_worker_loop_announces_all_coroutines(monkeypatch):
    from wd_notability.metadata import worker as worker_module
    from wd_notability.metadata import recent_changes as recent_changes_module
    from wd_notability.metadata import deletion as deletion_module
    from wd_notability.metadata import actors as actor_module

    printed: list[str] = []

    class DummyLock:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    async def fake_scan_loop(*, poll_seconds):
        return ("scan", poll_seconds)

    async def fake_deletion_loop(*, poll_seconds, batch_size):
        return ("deletion", poll_seconds, batch_size)

    async def fake_actor_backfill_loop(*, poll_seconds):
        return ("actor_backfill", poll_seconds)

    async def fake_actor_rename_loop(*, poll_seconds):
        return ("actor_rename", poll_seconds)

    async def fake_heartbeat_loop():
        return "heartbeat"

    created_tasks: list[str | None] = []

    def fake_create_task(coro, *, name=None):  # noqa: ANN001, ARG001
        created_tasks.append(name)
        return coro

    def fake_print(*args, **kwargs):  # noqa: ANN001, ARG001
        printed.append(" ".join(str(arg) for arg in args))

    monkeypatch.setattr(recent_changes_module.asyncio, "create_task", fake_create_task)
    monkeypatch.setattr(recent_changes_module, "_recent_changes_scan_loop", fake_scan_loop)
    monkeypatch.setattr(recent_changes_module, "acquire_file_lock", lambda *_args, **_kwargs: DummyLock())
    monkeypatch.setattr(deletion_module, "deletion_monitor_loop", fake_deletion_loop)
    monkeypatch.setattr(actor_module, "_actor_backfill_loop", fake_actor_backfill_loop)
    monkeypatch.setattr(actor_module, "_actor_rename_loop", fake_actor_rename_loop)
    monkeypatch.setattr(recent_changes_module, "_recent_changes_heartbeat_loop", fake_heartbeat_loop)
    monkeypatch.setattr("builtins.print", fake_print)

    asyncio.run(worker_module.recent_changes_worker_loop(poll_seconds=3.0))

    assert created_tasks == [
        "recent_changes.scan",
        "recent_changes.deletion",
        "recent_changes.actor_backfill",
        "recent_changes.actor_rename",
        "recent_changes.heartbeat",
    ]
    assert printed == [
        "Recent changes monitor starting coroutines: scan, deletion, actor-backfill, actor-rename, heartbeat"
    ]
