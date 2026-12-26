from dataclasses import replace
from types import SimpleNamespace

import pytest

import server.app as app_module
from wd_notability.content.policy import ContentPolicyConfig, ContentPolicyLoadResult


@pytest.mark.asyncio
async def test_startup_event_refuses_without_lookup_cache(tmp_path, monkeypatch):
    async def fake_to_thread(function, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr(app_module.asyncio, "to_thread", fake_to_thread)

    async def fake_load_content_policy_config():
        return ContentPolicyLoadResult(
            config=ContentPolicyConfig.defaults(),
            fetched=False,
        )

    monkeypatch.setattr(
        app_module,
        "load_content_policy_config",
        fake_load_content_policy_config,
    )

    class FakeLookupCache:
        def assert_ready(self, required_property_qids=()):
            raise RuntimeError("Lookup cache database is missing")

        def get_osm_usage(self):
            return {"Q42": {"count_all": 1, "count_nodes": 1, "count_ways": 0, "count_relations": 0}}

        def get_sdc_usage(self):
            return {"Q42": 1}

    monkeypatch.setattr(app_module, "lookup_cache", FakeLookupCache())

    with pytest.raises(RuntimeError, match="Lookup cache database is missing"):
        await app_module.startup_event()


@pytest.mark.asyncio
async def test_startup_event_checks_policy_property_qids(monkeypatch):
    async def fake_to_thread(function, *args, **kwargs):
        return function(*args, **kwargs)

    defaults = ContentPolicyConfig.defaults()
    config = replace(
        defaults,
        sources=replace(
            defaults.sources,
            strong_identifier_property_qid="Q333",  # test strong identifier class
        ),
        identifiers=replace(
            defaults.identifiers,
            online_account_property_qid="Q111",  # test online account class
            authority_control_property_qid="Q222",  # test authority control class
        ),
    )

    async def fake_load_content_policy_config():
        return ContentPolicyLoadResult(config=config, fetched=True)

    checked_qids = None

    class FakeLookupCache:
        def assert_ready(self, required_property_qids=()):
            nonlocal checked_qids
            checked_qids = tuple(required_property_qids)

    monkeypatch.setattr(app_module.asyncio, "to_thread", fake_to_thread)
    monkeypatch.setattr(
        app_module,
        "load_content_policy_config",
        fake_load_content_policy_config,
    )
    monkeypatch.setattr(app_module, "lookup_cache", FakeLookupCache())
    monkeypatch.setattr(
        app_module,
        "CACHE",
        SimpleNamespace(interest=None, pubsub=None),
    )
    monkeypatch.setattr(app_module, "_pubsub_reaper_loop", lambda: _never_started())

    await app_module.startup_event()
    assert checked_qids == (
        "Q111",  # test online account class
        "Q222",  # test authority control class
        "Q333",  # test strong identifier class
    )

    if app_module.PUBSUB_REAPER_TASK is not None:
        app_module.PUBSUB_REAPER_TASK.cancel()
        app_module.PUBSUB_REAPER_TASK = None


async def _never_started():
    return None
