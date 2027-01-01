from dataclasses import replace

import pytest

from wd_notability.content.identifiers import IdentifiersDetector
from wd_notability.content.policy import IdentifiersPolicyConfig
from wd_notability.models import NotabilityLevel


async def collect_signals(detector, entity):
    return [signal async for signal in detector.detect(entity)]


@pytest.mark.asyncio
async def test_identifiers_detector_treats_p963_as_weak(monkeypatch):
    detector = IdentifiersDetector()

    async def fake_policy_config():
        return IdentifiersPolicyConfig.defaults()

    monkeypatch.setattr(
        IdentifiersDetector,
        "_policy_config",
        staticmethod(fake_policy_config),
    )
    monkeypatch.setattr(IdentifiersDetector, "ONLINE_ACCOUNTS_PROPERTIES", set())
    monkeypatch.setattr(
        IdentifiersDetector,
        "ONLINE_ACCOUNTS_PROPERTY_QID",
        "Q105388954",  # online account identifier
    )
    monkeypatch.setattr(IdentifiersDetector, "AUTHORITY_CONTROL_PROPERTIES", set())
    monkeypatch.setattr(
        IdentifiersDetector,
        "AUTHORITY_CONTROL_PROPERTY_QID",
        "Q18614948",  # authority control
    )

    signals = await collect_signals(
        detector,
        {
            "claims": {
                "P963": [
                    {
                        "mainsnak": {
                            "datatype": "url",
                            "datavalue": {"value": "https://example.com/live"},
                        }
                    }
                ]
            }
        },
    )

    assert len(signals) == 1
    assert signals[0].level == NotabilityLevel.WEAK
    assert signals[0].key == "identifiers_not_identifier_weak"
    assert signals[0].properties["property"] == "P963"


@pytest.mark.asyncio
async def test_identifiers_detector_uses_policy_property_qids(monkeypatch):
    detector = IdentifiersDetector()
    current_policy = IdentifiersPolicyConfig(
        online_account_property_qid="Q111",  # test online account class
        authority_control_property_qid="Q222",  # test authority control class
    )

    async def fake_policy_config():
        return current_policy

    requested_qids = []

    async def fake_property_instances_for(qids):
        requested_qids.append(list(qids))
        return {
            "Q111": {"P111"},  # test online account property
            "Q222": {"P222"},  # test authority control property
            "Q333": {"P333"},  # replacement online account property
        }

    monkeypatch.setattr(
        IdentifiersDetector,
        "_policy_config",
        staticmethod(fake_policy_config),
    )
    monkeypatch.setattr(IdentifiersDetector, "ONLINE_ACCOUNTS_PROPERTIES", None)
    monkeypatch.setattr(IdentifiersDetector, "ONLINE_ACCOUNTS_PROPERTY_QID", None)
    monkeypatch.setattr(IdentifiersDetector, "AUTHORITY_CONTROL_PROPERTIES", None)
    monkeypatch.setattr(IdentifiersDetector, "AUTHORITY_CONTROL_PROPERTY_QID", None)
    monkeypatch.setattr(
        "wd_notability.content.identifiers.property_index.property_instances_for",
        fake_property_instances_for,
    )

    signals = await collect_signals(
        detector,
        {
            "claims": {
                "P111": [{"mainsnak": {"datatype": "external-id"}}],  # test online account property
                "P222": [{"mainsnak": {"datatype": "string"}}],  # test authority control property
            }
        },
    )

    assert requested_qids == [[
        "Q111",  # test online account class
        "Q222",  # test authority control class
    ]]
    assert [signal.key for signal in signals] == [
        "identifiers_identifier_online_account",
        "identifiers_not_identifier_authority_control",
    ]

    current_policy = replace(
        current_policy,
        online_account_property_qid="Q333",  # replacement online account class
    )
    await collect_signals(detector, {"claims": {}})

    assert requested_qids[-1] == ["Q333"]  # replacement online account class
    assert IdentifiersDetector.ONLINE_ACCOUNTS_PROPERTIES == {
        "P333",  # replacement online account property
    }
