from __future__ import annotations

from types import SimpleNamespace

import pytest

from wd_notability.interest import InterestManager
from wd_notability.redis_events import CacheChangeEvent, RedisEventBus


@pytest.mark.asyncio
async def test_redis_event_bus_uses_prefixed_channel_and_decodes_qids():
    bus = RedisEventBus(
        host="127.0.0.1",
        port=6379,
        database=0,
        prefix="wd-notability:test:",
    )
    try:
        assert bus.channel == "wd-notability:test:cache-changes"
        assert bus._decode_event(
            '{"v":1,"kind":"content","qids":[42,"Q99",42,"bad"]}'
        ) == CacheChangeEvent(kind="content", qids=(42, 99))
        assert bus._decode_event(
            '{"v":1,"kind":"external","qids":[],"all":true}'
        ) == CacheChangeEvent(
            kind="external", qids=(), all_interested=True
        )
        assert bus._decode_event('{"v":2,"kind":"content","qids":[42]}') is None
        assert bus._decode_event("not-json") is None
    finally:
        await bus.close()


@pytest.mark.asyncio
async def test_interest_manager_loads_event_once_and_routes_per_session():
    loads: list[list[str]] = []

    async def load(qids: list[str]):
        loads.append(list(qids))
        return {qid: f"snapshot:{qid}" for qid in qids}

    manager = InterestManager(
        SimpleNamespace(),
        worker_id="web",
        priority=10,
        wants_content=True,
        event_bus=SimpleNamespace(),
        change_loader=load,
    )
    first = manager.create_session()
    second = manager.create_session()
    await first.replace(["Q1", "Q2"])
    await second.replace(["Q2", "Q3"])
    while not manager._queue.empty():
        message = manager._queue.get_nowait()
        assert message is not None
        manager._apply_message(message)

    await manager._dispatch_events(
        CacheChangeEvent(kind="content", qids=(1, 2, 3, 4))
    )

    assert loads == [["Q1", "Q2", "Q3"]]
    assert await first.wait_for_updates(0.1) == {
        "Q1": "snapshot:Q1",
        "Q2": "snapshot:Q2",
    }
    assert await second.wait_for_updates(0.1) == {
        "Q2": "snapshot:Q2",
        "Q3": "snapshot:Q3",
    }


@pytest.mark.asyncio
async def test_interest_manager_filters_unwanted_event_kinds():
    loads: list[list[str]] = []

    async def load(qids: list[str]):
        loads.append(list(qids))
        return {}

    manager = InterestManager(
        SimpleNamespace(),
        worker_id="inlinks",
        priority=1,
        wants_content=True,
        event_bus=SimpleNamespace(),
        change_loader=load,
    )
    session = manager.create_session()
    await session.replace(["Q42"])
    message = manager._queue.get_nowait()
    assert message is not None
    manager._apply_message(message)

    await manager._dispatch_events(
        CacheChangeEvent(kind="inlinks", qids=(42,))
    )
    await manager._dispatch_events(
        CacheChangeEvent(
            kind="external", qids=(), all_interested=True
        )
    )

    assert loads == []
    assert await session.wait_for_updates(0.01) is None


@pytest.mark.asyncio
async def test_external_generation_reloads_all_web_interest():
    loads: list[list[str]] = []

    async def load(qids: list[str]):
        loads.append(list(qids))
        return {qid: qid for qid in qids}

    manager = InterestManager(
        SimpleNamespace(),
        worker_id="web",
        priority=10,
        wants_content=True,
        wants_inlinks=True,
        event_bus=SimpleNamespace(),
        change_loader=load,
    )
    session = manager.create_session()
    await session.replace(["Q42", "Q99"])
    message = manager._queue.get_nowait()
    assert message is not None
    manager._apply_message(message)

    await manager._dispatch_events(
        CacheChangeEvent(
            kind="external", qids=(), all_interested=True
        )
    )

    assert loads == [["Q42", "Q99"]]
    assert await session.wait_for_updates(0.1) == {
        "Q42": "Q42",
        "Q99": "Q99",
    }
