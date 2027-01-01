from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
import pytest

from wd_notability.content import policy
from wd_notability.content.sources import SOURCES_DETECTOR
from wd_notability.models import NotabilityLevel


def _response(payload: object) -> httpx.Response:
    request = httpx.Request("GET", "https://www.wikidata.org/w/api.php")
    return httpx.Response(status_code=200, json=payload, request=request)


@pytest.mark.asyncio
async def test_load_content_policy_config_reads_jsonc_and_revision_timestamp(monkeypatch):
    monkeypatch.setattr(policy, "_CONTENT_POLICY_CACHE", None)
    monkeypatch.setattr(policy, "_CONTENT_POLICY_CACHE_LOADED_AT", 0.0)
    monkeypatch.setattr(policy, "CONTENT_POLICY_PAGE_TITLE", "Wikidata:Test policy page")

    raw_content = """{
      // strong identifiers and source lists
      "sources": {
        "strong_identifier_property_qid": "Q123456",
        "strong_reference_properties": ["P1", "P2",],
        "weak_reference_properties": ["P3",],
        "other_strong_properties": ["P4",],
        "weak_properties": ["P5",],
      },
      "identifiers": {
        "identifier_property_qids": {
          "online_account": "Q654321",
          "authority_control": "Q111111",
        },
      },
    }"""

    async def fake_get_with_timings(url, *, params=None):  # noqa: ANN001
        assert url == policy.WIKIDATA_API_URL
        assert params["titles"] == "Wikidata:Test policy page"
        return _response(
            {
                "query": {
                    "pages": {
                        "123": {
                            "pageid": 123,
                            "revisions": [
                                {
                                    "revid": 456,
                                    "timestamp": "2026-08-18T01:02:03Z",
                                    "slots": {
                                        "main": {
                                            "content": raw_content,
                                        }
                                    },
                                }
                            ],
                        }
                    }
                }
            }
        ), SimpleNamespace()

    monkeypatch.setattr(policy.content_wikidata_session, "get_with_timings", fake_get_with_timings)

    result = await policy.load_content_policy_config(force=True)
    cached_result = await policy.load_content_policy_config()

    assert result.fetched is True
    assert result.refresh_performed is True
    assert cached_result.refresh_performed is False
    assert result.config.page_title == "Wikidata:Test policy page"
    assert result.config.revision_id == 456
    assert result.config.last_modified == datetime(2026, 8, 18, 1, 2, 3, tzinfo=UTC)
    assert result.config.sources.strong_identifier_property_qid == "Q123456"
    assert result.config.sources.strong_reference_properties == ("P1", "P2")
    assert result.config.sources.weak_reference_properties == ("P3",)
    assert result.config.sources.other_strong_properties == ("P4",)
    assert result.config.sources.weak_properties == ("P5",)
    assert result.config.identifiers.online_account_property_qid == "Q654321"
    assert result.config.identifiers.authority_control_property_qid == "Q111111"
    assert result.config.required_property_qids == (
        "Q654321",
        "Q111111",
        "Q123456",
    )


@pytest.mark.asyncio
async def test_sync_content_policy_state_writes_last_modified_timestamp(monkeypatch):
    async def fake_to_thread(function, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr(policy.asyncio, "to_thread", fake_to_thread)
    config = policy.ContentPolicyConfig(
        page_title="Wikidata:Test policy page",
        revision_id=456,
        last_modified=datetime(2026, 8, 18, 1, 2, 3, tzinfo=UTC),
        sources=policy.SourcesPolicyConfig.defaults(),
        identifiers=policy.IdentifiersPolicyConfig.defaults(),
    )

    async def fake_load_content_policy_config(*, force=False):  # noqa: ANN001
        assert force is True
        return policy.ContentPolicyLoadResult(
            config=config,
            fetched=True,
            refresh_performed=True,
        )

    recorded: dict[str, object] = {}

    async def fake_set_content_policy_updated_at(cache, value):  # noqa: ANN001
        recorded["cache"] = cache
        recorded["value"] = value
        return value

    monkeypatch.setattr(policy, "load_content_policy_config", fake_load_content_policy_config)
    monkeypatch.setattr(policy.cache_state, "set_content_policy_updated_at", fake_set_content_policy_updated_at)
    monkeypatch.setattr(policy.lookup_cache, "reload_snapshot", lambda: (2, 2, 3))

    sentinel_cache = object()
    loaded = await policy.sync_content_policy_state(sentinel_cache, force=True)

    assert loaded == config
    assert recorded == {"cache": sentinel_cache, "value": config.last_modified}


@pytest.mark.asyncio
async def test_sync_content_policy_state_skips_lookup_reload_within_refresh_window(monkeypatch):
    config = policy.ContentPolicyConfig.defaults()

    async def fake_load_content_policy_config(*, force=False):  # noqa: ANN001
        return policy.ContentPolicyLoadResult(
            config=config,
            fetched=False,
            refresh_performed=False,
        )

    def unexpected_reload():
        raise AssertionError("lookup snapshot reload was not expected")

    monkeypatch.setattr(policy, "load_content_policy_config", fake_load_content_policy_config)
    monkeypatch.setattr(policy.lookup_cache, "reload_snapshot", unexpected_reload)

    assert await policy.sync_content_policy_state(object()) == config


@pytest.mark.asyncio
async def test_sync_content_policy_state_keeps_running_when_lookup_reload_fails(
    monkeypatch,
    caplog,
):
    async def fake_to_thread(function, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr(policy.asyncio, "to_thread", fake_to_thread)
    config = policy.ContentPolicyConfig.defaults()

    async def fake_load_content_policy_config(*, force=False):  # noqa: ANN001
        return policy.ContentPolicyLoadResult(
            config=config,
            fetched=False,
            refresh_performed=True,
        )

    def fail_reload():
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(policy, "load_content_policy_config", fake_load_content_policy_config)
    monkeypatch.setattr(policy.lookup_cache, "reload_snapshot", fail_reload)

    assert await policy.sync_content_policy_state(object()) == config
    assert "Keeping previous in-memory lookup snapshot" in caplog.text


@pytest.mark.asyncio
async def test_sources_detector_uses_remote_policy_lists(monkeypatch):
    custom_policy = policy.ContentPolicyConfig(
        page_title="Wikidata:Test policy page",
        revision_id=456,
        last_modified=datetime(2026, 8, 18, 1, 2, 3, tzinfo=UTC),
        sources=policy.SourcesPolicyConfig(
            strong_identifier_property_qid="Q999999",
            strong_reference_properties=("P111",),
            weak_reference_properties=("P222",),
            other_strong_properties=("P333",),
            weak_properties=("P444",),
        ),
        identifiers=policy.IdentifiersPolicyConfig.defaults(),
    )

    async def fake_load_content_policy_config(*, force=False):  # noqa: ANN001
        return policy.ContentPolicyLoadResult(config=custom_policy, fetched=False)

    async def fake_property_instances_for(qids):  # noqa: ANN001
        assert qids == ["Q999999"]
        return {"Q999999": {"P555"}}

    monkeypatch.setattr("wd_notability.content.sources.load_content_policy_config", fake_load_content_policy_config)
    monkeypatch.setattr("wd_notability.content.sources.property_index.property_instances_for", fake_property_instances_for)
    monkeypatch.setattr(
        "wd_notability.content.sources.SourcesDetector.PROPERTIES_THAT_SUGGEST_STRONG_NOTABILITY",
        None,
    )
    monkeypatch.setattr(
        "wd_notability.content.sources.SourcesDetector.PROPERTIES_THAT_SUGGEST_STRONG_NOTABILITY_QID",
        None,
    )

    entity = {
        "claims": {
            "P10": [
                {
                    "mainsnak": {"datavalue": {"value": "x"}},
                    "references": [
                        {"snaks": {"P111": [{"datavalue": {"value": "strong ref"}}]}},
                        {"snaks": {"P222": [{"datavalue": {"value": "weak ref"}}]}},
                    ],
                }
            ],
            "P333": [{"mainsnak": {"datavalue": {"value": "strong top"}}}],
            "P444": [{"mainsnak": {"datavalue": {"value": "weak top"}}}],
            "P555": [{"mainsnak": {"datavalue": {"value": "identifier"}}}],
        }
    }

    signals = [signal async for signal in SOURCES_DETECTOR.detect(entity)]

    assert [signal.key for signal in signals] == [
        "sources_strong_reference_property",
        "sources_weak_reference_property",
        "sources_strong_identifier",
        "sources_other_strong_property",
        "sources_other_weak_property",
    ]
    assert [signal.level for signal in signals] == [
        NotabilityLevel.STRONG,
        NotabilityLevel.WEAK,
        NotabilityLevel.STRONG,
        NotabilityLevel.STRONG,
        NotabilityLevel.WEAK,
    ]
    assert signals[0].properties["property"] == "P111"
    assert signals[2].properties["property"] == "P555"
