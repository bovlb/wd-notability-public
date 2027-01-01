from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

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
@pytest.mark.parametrize(
    "lookup_result", [RuntimeError("replica unavailable"), [], [SimpleNamespace(actor_id=7, actor_name="New name")]]
)
async def test_actor_rename_pass_does_not_advance_cursor_after_lookup_failure(
    monkeypatch,
    lookup_result,
):
    from wd_notability.metadata import actors as actor_module

    cache = SimpleNamespace(
        lookup_actor_ids=AsyncMock(return_value={"Old name": 7, "Another": 8}),
        upsert_actor_many=AsyncMock(),
    )
    monkeypatch.setattr(actor_module, "CACHE", cache)
    events = Mock(return_value=[(101, "Old_name"), (102, "Another")])
    monkeypatch.setattr(actor_module.CREATIONS, "fetch_actor_rename_rows", events)
    lookup = Mock(side_effect=[lookup_result])
    monkeypatch.setattr(actor_module.CREATIONS, "fetch_actor_metadata_from_ids", lookup)
    save = AsyncMock()
    monkeypatch.setattr(actor_module, "_save_actor_rename_state", save)

    with pytest.raises(RuntimeError):
        await actor_module._run_actor_rename_pass(100)

    lookup.assert_called_once_with([7, 8])
    cache.upsert_actor_many.assert_not_awaited()
    save.assert_not_awaited()


@pytest.mark.asyncio
async def test_actor_rename_replays_history_and_resumes_after_cache_write(monkeypatch):
    from wd_notability.metadata import actors as module

    state = {"actor_rename_worker_cursor": '{"cursor_id": 700000000}'}
    cache = SimpleNamespace(lookup_actor_ids=AsyncMock(return_value={"Mangilobaby": 7}))
    current = SimpleNamespace(actor_id=7, actor_name="Mangilo")
    cache.upsert_actor_many = AsyncMock(return_value=1)

    async def save(cache, key, value):
        cache.upsert_actor_many.assert_awaited_once_with([current])
        state[key] = value

    monkeypatch.setattr(module, "CACHE", cache)
    monkeypatch.setattr(module.cache_state, "get_lookup_state", AsyncMock(side_effect=lambda cache, key: state.get(key)))
    monkeypatch.setattr(module.cache_state, "set_lookup_state", save)
    events = Mock(return_value=[(101, "Old_name"), (673048577, "Mangilobaby")])
    monkeypatch.setattr(module.CREATIONS, "fetch_actor_rename_rows", events)
    lookup = Mock(return_value=[current])
    monkeypatch.setattr(module.CREATIONS, "fetch_actor_metadata_from_ids", lookup)

    assert await module._load_actor_rename_state() == 0
    assert await module._run_actor_rename_pass(0) == (673048577, 2, True)
    cache.lookup_actor_ids.assert_awaited_once_with(["Old name", "Mangilobaby"])
    lookup.assert_called_once_with([7])
    assert await module._load_actor_rename_state() == 673048577

    cache.lookup_actor_ids.return_value = {}
    events.return_value = [(673048578, "Uncached")]
    assert await module._run_actor_rename_pass(673048577) == (673048578, 1, True)
    assert await module._load_actor_rename_state() == 673048578
    lookup.assert_called_once_with([7])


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
