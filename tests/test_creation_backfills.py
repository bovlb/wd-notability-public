from __future__ import annotations

from types import SimpleNamespace

import pytest


@pytest.mark.asyncio
async def test_revision_backfill_persists_current_start_before_scanning(monkeypatch):
    from wd_notability.metadata import recent_changes as cursor_module
    from wd_notability.metadata import revision_creation as module

    saved: list[tuple[str, int]] = []

    async def fake_get(_cache, _key):
        return None

    async def fake_set(_cache, key, cursor_id):
        saved.append((key, cursor_id))

    async def fake_to_thread(function):
        return function()

    monkeypatch.setattr(cursor_module.cache_state, "get_lookup_state", fake_get)
    monkeypatch.setattr(cursor_module.cache_state, "set_descending_cursor_state", fake_set)
    monkeypatch.setattr(cursor_module.asyncio, "to_thread", fake_to_thread)
    monkeypatch.setattr(module.CREATIONS, "bootstrap_revision_creation_cursor", lambda: 1234)

    assert await module._load_revision_creation_state() == 1234
    assert saved == [(module.REVISION_CREATION_LOOKUP_STATE_KEY, 1234)]


@pytest.mark.asyncio
async def test_revision_queue_stats_does_not_persist_a_bootstrap_cursor(monkeypatch):
    from wd_notability.metadata import revision_creation as module

    async def fake_load(*, persist_bootstrap):
        assert persist_bootstrap is False
        return 1234

    monkeypatch.setattr(module, "_load_revision_creation_state", fake_load)
    monkeypatch.setattr(
        module.CREATIONS,
        "count_revision_creation_backlog",
        lambda *, start_rev_id: 99 if start_rev_id == 1234 else 0,
    )

    assert await module._revision_creation_queue_stats() == {
        "revision_creation_backfill": 99,
        "total": 99,
    }


@pytest.mark.asyncio
async def test_revision_backfill_exits_at_source_exhaustion(monkeypatch):
    from wd_notability.metadata import revision_creation as module

    starts: list[int] = []
    saved: list[int | None] = []
    source_row = SimpleNamespace(qid="Q42", creator_actor_id=7, creation_time=1)
    initialized_boundaries: list[float] = []

    async def fake_initialize():
        initialized_boundaries.append(123.0)
        return 123.0, 7, 123.0

    async def fake_load():
        return 100

    def fake_fetch(*, start_rev_id, limit):
        starts.append(start_rev_id)
        if start_rev_id == 100:
            return [source_row], 50
        return [], None

    async def fake_upsert(cache, rows, **kwargs):
        assert rows == [source_row]
        assert kwargs["emit_trace"] is False
        return 1, "range"

    async def fake_save(cursor_id):
        saved.append(cursor_id)

    async def fake_to_thread(function, **kwargs):
        return function(**kwargs)

    monkeypatch.setattr(module, "_load_revision_creation_state", fake_load)
    monkeypatch.setattr(module, "_initialize_recent_changes_state", fake_initialize)
    monkeypatch.setattr(module.CREATIONS, "fetch_creation_metadata_from_revisions", fake_fetch)
    monkeypatch.setattr(module, "_upsert_creation_rows", fake_upsert)
    monkeypatch.setattr(module, "_save_revision_creation_state", fake_save)
    monkeypatch.setattr(module.asyncio, "to_thread", fake_to_thread)

    await module._revision_creation_backfill_loop(poll_seconds=0)

    assert starts == [100, 50]
    assert saved == [50]
    assert len(initialized_boundaries) == 1


@pytest.mark.asyncio
async def test_archive_backfill_propagates_source_failure(monkeypatch):
    from wd_notability.metadata import archive_creation as module

    async def fake_load():
        return 100

    async def fake_initialize():
        return 123.0, 7, 123.0

    def fake_fetch(*, start_ar_id, limit):
        raise RuntimeError("replica unavailable")

    async def fake_to_thread(function, **kwargs):
        return function(**kwargs)

    monkeypatch.setattr(module, "_load_archive_creation_state", fake_load)
    monkeypatch.setattr(module, "_initialize_recent_changes_state", fake_initialize)
    monkeypatch.setattr(module.CREATIONS, "fetch_creation_metadata_from_archives", fake_fetch)
    monkeypatch.setattr(module.asyncio, "to_thread", fake_to_thread)

    with pytest.raises(RuntimeError, match="replica unavailable"):
        await module._archive_creation_backfill_loop(poll_seconds=0)
