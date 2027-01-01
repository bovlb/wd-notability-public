from types import SimpleNamespace
import json

from fastapi import HTTPException
import pytest

import server.app as app_module
import server.routes_api as routes_api
from server.app import _normalize_subscription_items, _subscription_event_stream
from server.schemas import SubscribeItem, SubscribeRequest
from wd_notability.models import EvaluationReason, EvaluationResult, NotabilityCriterion, NotabilityLevel


def test_normalize_subscription_items_accepts_legacy_qids():
    request = SubscribeRequest(qids=["q42", "Q42", "not-a-qid"])

    assert _normalize_subscription_items(request) == {"Q42": EvaluationReason.PAGE}


def test_normalize_subscription_items_keeps_highest_reason():
    request = SubscribeRequest(
        qids=["Q42"],
        items=[
            SubscribeItem(qid="q42", reason="text"),
            SubscribeItem(qid="Q42", reason="create"),
            SubscribeItem(qid="Q99", reason="use"),
            SubscribeItem(qid="Q100", reason="not-real"),
        ],
    )

    assert _normalize_subscription_items(request) == {
        "Q42": EvaluationReason.PAGE,
        "Q99": EvaluationReason.USE,
        "Q100": EvaluationReason.PAGE,
    }


@pytest.mark.asyncio
async def test_api_creations_uses_creation_metadata_cache(monkeypatch):
    calls: list[tuple[str, object]] = []

    class FakeCache:
        async def list_creation_metadata(self, *, start, end, creator_actor_ids=None):
            calls.append(("list_creation_metadata", start, end, tuple(creator_actor_ids or ())))
            return [
                SimpleNamespace(qid="Q42", creator_actor_id=1, creation_time=123),
                SimpleNamespace(qid="Q99", creator_actor_id=2, creation_time=456),
            ]

    async def fake_lookup_creator_actor_ids(creators):
        calls.append(("lookup_creator_actor_ids", tuple(creators)))
        return {}

    async def fake_lookup_creator_names(actor_ids):
        calls.append(("lookup_creator_names", tuple(actor_ids)))
        return {1: "Alice", 2: "Bob"}

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(routes_api, "web_lookup_creator_actor_ids", fake_lookup_creator_actor_ids)
    monkeypatch.setattr(routes_api, "web_lookup_creator_names", fake_lookup_creator_names)

    payload = await routes_api.api_creations(
        start="2026-07-17T22:13:28Z",
        end="2026-07-18T22:13:28Z",
        creators=[],
    )

    assert calls == [
        ("list_creation_metadata", "2026-07-17T22:13:28Z", "2026-07-18T22:13:28Z", ()),
        ("lookup_creator_names", (1, 2)),
    ]
    assert payload["items"] == [
        {"qid": "Q42", "creator": "Alice", "creation_time": 123},
        {"qid": "Q99", "creator": "Bob", "creation_time": 456},
    ]


@pytest.mark.asyncio
async def test_api_creations_normalizes_date_only_and_rfc3339_offsets(monkeypatch):
    calls: list[tuple[str, str]] = []

    class FakeCache:
        async def list_creation_metadata(self, *, start, end, creator_actor_ids=None):
            calls.append((start, end))
            return []

    monkeypatch.setattr(app_module, "CACHE", FakeCache())

    payload = await routes_api.api_creations(
        start="2026-07-17",
        end="2026-07-18T02:00:00+02:00",
        creators=[],
    )

    assert calls == [("2026-07-17T00:00:00Z", "2026-07-18T00:00:00Z")]
    assert payload["start"] == "2026-07-17T00:00:00Z"
    assert payload["end"] == "2026-07-18T00:00:00Z"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("start", "end", "detail"),
    [
        ("", "2026-07-18", "start must not be blank"),
        ("not-a-date", "2026-07-18", "start must be YYYY-MM-DD"),
        ("2026-07-17T12:00:00", "2026-07-18", "start must be YYYY-MM-DD"),
        ("2026-07-18", "2026-07-17", "start must be earlier than end"),
        ("2026-07-18", "2026-07-18", "start must be earlier than end"),
    ],
)
async def test_api_creations_rejects_invalid_windows(start, end, detail):
    with pytest.raises(HTTPException) as excinfo:
        await routes_api.api_creations(start=start, end=end, creators=[])

    assert excinfo.value.status_code == 422
    assert detail in excinfo.value.detail


@pytest.mark.asyncio
async def test_api_creations_filters_by_creators(monkeypatch):
    calls: list[tuple[str, object]] = []

    class FakeCache:
        async def list_creation_metadata(self, *, start, end, creator_actor_ids=None):
            calls.append(("list_creation_metadata", start, end, tuple(creator_actor_ids or ())))
            return [SimpleNamespace(qid="Q42", creator_actor_id=1, creation_time=123)]

    async def fake_lookup_creator_actor_ids(creators):
        calls.append(("lookup_creator_actor_ids", tuple(creators)))
        return {"alice": 1}

    async def fake_lookup_creator_names(actor_ids):
        calls.append(("lookup_creator_names", tuple(actor_ids)))
        return {1: "Alice"}

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(routes_api, "web_lookup_creator_actor_ids", fake_lookup_creator_actor_ids)
    monkeypatch.setattr(routes_api, "web_lookup_creator_names", fake_lookup_creator_names)

    payload = await routes_api.api_creations(
        start="2026-07-17T22:13:28Z",
        end="2026-07-18T22:13:28Z",
        creators=["alice"],
    )

    assert calls == [
        ("lookup_creator_actor_ids", ("alice",)),
        ("list_creation_metadata", "2026-07-17T22:13:28Z", "2026-07-18T22:13:28Z", (1,)),
        ("lookup_creator_names", (1,)),
    ]
    assert payload["items"] == [{"qid": "Q42", "creator": "Alice", "creation_time": 123}]


@pytest.mark.asyncio
async def test_api_creations_normalizes_underscores_in_creators(monkeypatch):
    calls: list[tuple[str, object]] = []

    class FakeCache:
        async def list_creation_metadata(self, *, start, end, creator_actor_ids=None):
            calls.append(("list_creation_metadata", start, end, tuple(creator_actor_ids or ())))
            return [SimpleNamespace(qid="Q42", creator_actor_id=1, creation_time=123)]

    async def fake_lookup_creator_actor_ids(creators):
        calls.append(("lookup_creator_actor_ids", tuple(creators)))
        return {"Alice Example": 1}

    async def fake_lookup_creator_names(actor_ids):
        calls.append(("lookup_creator_names", tuple(actor_ids)))
        return {1: "Alice Example"}

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(routes_api, "web_lookup_creator_actor_ids", fake_lookup_creator_actor_ids)
    monkeypatch.setattr(routes_api, "web_lookup_creator_names", fake_lookup_creator_names)

    payload = await routes_api.api_creations(
        start="2026-07-17T22:13:28Z",
        end="2026-07-18T22:13:28Z",
        creators=["Alice_Example"],
    )

    assert calls == [
        ("lookup_creator_actor_ids", ("Alice Example",)),
        ("list_creation_metadata", "2026-07-17T22:13:28Z", "2026-07-18T22:13:28Z", (1,)),
        ("lookup_creator_names", (1,)),
    ]
    assert payload["items"] == [{"qid": "Q42", "creator": "Alice Example", "creation_time": 123}]


@pytest.mark.asyncio
async def test_api_creations_returns_empty_for_unresolved_creators(monkeypatch):
    calls: list[tuple[str, object]] = []

    class FakeCache:
        async def list_creation_metadata(self, *, start, end, creator_actor_ids=None):
            calls.append(("list_creation_metadata", start, end, tuple(creator_actor_ids or ())))
            return [SimpleNamespace(qid="Q42", creator_actor_id=1, creation_time=123)]

    async def fake_lookup_creator_actor_ids(creators):
        calls.append(("lookup_creator_actor_ids", tuple(creators)))
        return {}

    async def fake_lookup_creator_names(actor_ids):
        calls.append(("lookup_creator_names", tuple(actor_ids)))
        return {}

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(routes_api, "web_lookup_creator_actor_ids", fake_lookup_creator_actor_ids)
    monkeypatch.setattr(routes_api, "web_lookup_creator_names", fake_lookup_creator_names)

    with pytest.raises(HTTPException, match="No actor IDs found for creators:"):
        await routes_api.api_creations(
            start="2026-07-17T22:13:28Z",
            end="2026-07-18T22:13:28Z",
            creators=["missing-user"],
        )

    assert calls == [
        ("lookup_creator_actor_ids", ("missing-user",)),
    ]


class FakeRequest:
    def __init__(self, disconnected=False):
        self.disconnected = disconnected

    async def is_disconnected(self):
        return self.disconnected


@pytest.mark.asyncio
async def test_subscription_event_stream_traces_badge_served(monkeypatch):
    captured: list = []

    class FakeTrace:
        async def record_event(self, record):
            captured.append(record)
            return 1

    class FakeSession:
        async def replace(self, qids):
            return None

        async def clear(self):
            return None

        async def close(self):
            return None

    class FakeManager:
        def create_session(self):
            return FakeSession()

        async def close(self):
            return None

    class FakeInterest:
        async def create_interest_manager(self, **kwargs):
            return FakeManager()

    class FakeCache:
        item_trace = FakeTrace()
        interest = FakeInterest()

        async def get_subscription_snapshots(self, qids):
            assert qids == ["Q42"]
            return {
                "Q42": SimpleNamespace(
                    evaluation=fake_result,
                    content_stale=True,
                    creator="Alice",
                    creation_time=123,
                )
            }

    fake_result = SimpleNamespace(
        levels_str={
            "N": "none",
            "N1": "none",
            "N2a": "none",
            "N2b": "none",
            "N3": "none",
            "N3_inlinks": "none",
            "N3_osm": "unknown",
            "N3_wikisub": "unknown",
            "N3_sdc": "unknown",
        },
        n1="none",
        n2a="none",
        n2b="none",
        n=NotabilityLevel.NONE,
        n3_inlinks="none",
        n3_osm="unknown",
        n3_wikisub="unknown",
        n3_sdc="unknown",
        is_redirect=False,
        has_claims_count=1,
        has_sitelinks_count=1,
        inlinks_count=1,
        is_deleted=False,
        redirect_target=None,
        content_last_revid=123,
        recent_changes_last_revid=456,
    )

    async def fake_sleep_or_shutdown(seconds):
        return True

    async def fake_touch(subscription_id):
        return None

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(app_module, "SHUTDOWN_EVENT", None)
    monkeypatch.setattr(app_module, "ITEM_TRACE_ENABLED", True)
    monkeypatch.setattr(app_module, "WEB_INTEREST_MANAGER", None)
    monkeypatch.setattr(app_module, "_sleep_or_shutdown", fake_sleep_or_shutdown)
    monkeypatch.setattr(app_module, "_touch_gadget_subscription", fake_touch)

    messages = [
        message
        async for message in app_module._subscription_event_stream(
            "sub-1",
            {"Q42"},
            FakeRequest(),
        )
    ]

    assert messages[0] == 'data: {"event": "primed", "subscription_id": "sub-1", "qid_count": 1}\n\n'
    assert len(captured) == 1
    assert captured[0].event_type == "badge_served"
    assert captured[0].worker_name == "web"
    assert captured[0].details["creator"] == "Alice"
    assert captured[0].details["creation_time"] == 123
    assert "changed_fields" in captured[0].details
    assert "content_last_revid" in captured[0].details["changed_fields"]
    assert "content_stale" in captured[0].details["changed_fields"]
    assert "creator" in captured[0].details["changed_fields"]
    assert captured[0].details["stream"] == "gadget_subscription"
    assert '"content_stale": true' in messages[1]


@pytest.mark.asyncio
async def test_start_interest_stream_reuses_web_manager(monkeypatch):
    calls: list[dict[str, object]] = []

    class FakeSession:
        async def replace(self, qids):
            calls.append({"replace": list(qids)})

    class FakeManager:
        def create_session(self):
            calls.append({"create_session": True})
            return FakeSession()

    class FakeInterest:
        async def create_interest_manager(self, **kwargs):
            calls.append(dict(kwargs))
            return FakeManager()

    class FakeCache:
        interest = FakeInterest()

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(app_module, "WEB_INTEREST_MANAGER", None)

    first = await app_module._start_interest_stream(
        owner_id="gadget",
        session_id="sub-1",
        qids=["Q1"],
        worker_id="gadget:sub-1",
        priority=10,
        wants_content=True,
        wants_inlinks=True,
    )
    second = await app_module._start_interest_stream(
        owner_id="gadget",
        session_id="sub-2",
        qids=["Q2"],
        worker_id="gadget:sub-2",
        priority=10,
        wants_content=True,
        wants_inlinks=True,
    )

    assert calls[0]["worker_id"] == "web"
    assert calls[0]["priority"] == 10
    assert calls[0]["wants_content"] is True
    assert calls[0]["wants_inlinks"] is True
    assert calls.count({"create_session": True}) == 2
    assert calls.count({"replace": ["Q1"]}) == 1
    assert calls.count({"replace": ["Q2"]}) == 1
    assert first[0] is second[0]
    assert first[1] is not second[1]


@pytest.mark.asyncio
async def test_api_pubsub_debug_includes_worker_ids(monkeypatch):
    limits: list[int] = []

    class FakeInterest:
        async def list_interest_items(self, limit=None):
            limits.append(limit)
            return [
                {
                    "qid": "Q42",
                    "session_rows": 2,
                    "lease_rows": 2,
                    "total_priority": 20,
                    "wants_content": True,
                    "wants_inlinks": False,
                    "owner_count": 1,
                    "workers": [
                        {
                            "worker_id": "web",
                            "session_rows": 2,
                            "total_priority": 20,
                            "wants_content": True,
                            "wants_inlinks": False,
                            "wants_content_rows": 1,
                            "wants_inlinks_rows": 0,
                        }
                    ],
                }
            ]

        async def interest_stats(self):
            return {"entries": 1}

    class FakeCache:
        interest = FakeInterest()

    monkeypatch.setattr(app_module, "CACHE", FakeCache())

    payload = await routes_api.api_pubsub_debug()

    assert payload["items"][0]["workers"][0]["worker_id"] == "web"
    assert limits == [routes_api.PUBSUB_DEBUG_DEFAULT_LIMIT]


@pytest.mark.asyncio
async def test_pubsub_event_stream_traces_badge_served(monkeypatch):
    calls: list[str] = []

    class FakeSession:
        async def replace(self, qids):
            calls.append(f"replace:{','.join(qids)}")

        async def close(self):
            calls.append("session_closed")

    class FakeManager:
        def create_session(self):
            calls.append("create_session")
            return FakeSession()

        async def close(self):
            calls.append("manager_closed")

    class FakeInterest:
        async def create_interest_lease(self, **kwargs):
            calls.append(f"create_interest_lease:{kwargs['owner_id']}:{kwargs['lease_id']}")
            return None

        async def create_interest_manager(self, **kwargs):
            calls.append(f"create_interest_manager:{kwargs['worker_id']}")
            return FakeManager()

    class FakePubsub:
        async def create_interest_lease(self, **kwargs):
            return None

        async def refresh_interest_lease(self, **kwargs):
            return None

        async def create_pubsub_lease(self, **kwargs):
            return None

        async def refresh_pubsub_lease(self, **kwargs):
            return None

    class FakeCache:
        pubsub = FakePubsub()
        interest = FakeInterest()

        async def get_subscription_snapshots(self, qids):
            assert qids == ["Q42"]
            return {
                "Q42": SimpleNamespace(
                    evaluation=fake_result,
                    content_stale=True,
                    creator="Alice",
                    creation_time=123,
                )
            }

    fake_result = SimpleNamespace(
        levels_str={
            "N": "none",
            "N1": "none",
            "N2a": "none",
            "N2b": "none",
            "N3": "none",
            "N3_inlinks": "none",
            "N3_osm": "unknown",
            "N3_wikisub": "unknown",
            "N3_sdc": "unknown",
        },
        n1="none",
        n2a="none",
        n2b="none",
        n=NotabilityLevel.NONE,
        n3_inlinks="none",
        n3_osm="unknown",
        n3_wikisub="unknown",
        n3_sdc="unknown",
        is_redirect=False,
        has_claims_count=1,
        has_sitelinks_count=1,
        inlinks_count=1,
        is_deleted=True,
        redirect_target=None,
        content_last_revid=123,
        recent_changes_last_revid=456,
    )

    async def fake_sleep_or_shutdown(seconds):
        return True

    async def fake_get_pubsub_subscription_qids(session_id):
        return ["Q42"]

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(app_module, "SHUTDOWN_EVENT", None)
    monkeypatch.setattr(app_module, "WEB_INTEREST_MANAGER", None)
    monkeypatch.setattr(app_module, "_get_pubsub_subscription_qids", fake_get_pubsub_subscription_qids)
    monkeypatch.setattr(app_module, "_sleep_or_shutdown", fake_sleep_or_shutdown)

    messages = [
        message
        async for message in routes_api._pubsub_event_stream(
            "gadget",
            "sub-1",
            FakeRequest(),
            after_event_id=0,
        )
    ]

    assert messages[0] == 'data: {"event": "primed", "owner_id": "gadget", "session_id": "sub-1", "qid_count": 1}\n\n'
    assert messages[1] == 'data: {"event": "primed_count", "owner_id": "gadget", "session_id": "sub-1", "qid_count": 1}\n\n'
    assert any(message.startswith('data: {"event": "summary_change"') for message in messages)
    assert "create_interest_manager:web" in calls
    assert "create_interest_lease:gadget:sub-1" not in calls
    summary_change = next(message for message in messages if '"event": "summary_change"' in message)
    payload = json.loads(summary_change.removeprefix("data: ").strip())
    assert "n3_wikisub" not in payload
    assert "n3_inlinks" not in payload
    assert payload["levels"]["N3_wikisub"] == "unknown"
    assert '"content_stale": true' in "".join(messages)


@pytest.mark.asyncio
async def test_pubsub_event_stream_queries_distinct_qids_in_progressive_batches(monkeypatch):
    queried_batches: list[list[str]] = []
    sleep_delays: list[float] = []

    class FakeSession:
        async def replace(self, qids):
            return None

        async def close(self):
            return None

    class FakeManager:
        def create_session(self):
            return FakeSession()

    class FakeInterest:
        async def create_interest_manager(self, **kwargs):
            return FakeManager()

    class FakeCache:
        interest = FakeInterest()

        async def get_subscription_snapshots(self, qids):
            queried_batches.append(list(qids))
            return {
                qid: SimpleNamespace(
                    evaluation=evaluations[qid],
                    content_stale=False,
                    creator=None,
                    creation_time=None,
                )
                for qid in qids
            }

    evaluations = {qid: EvaluationResult(qid=qid) for qid in ("Q1", "Q2", "Q3")}
    for result in evaluations.values():
        result.set(NotabilityCriterion.N1, NotabilityLevel.STRONG)

    async def fake_get_pubsub_subscription_qids(session_id):
        return ["Q3", "Q1", "Q2", "Q1"]

    async def fake_sleep_or_shutdown(seconds):
        sleep_delays.append(seconds)
        return len(sleep_delays) == 2

    async def fake_record_badge_served(**kwargs):
        return None

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(app_module, "SHUTDOWN_EVENT", None)
    monkeypatch.setattr(app_module, "WEB_INTEREST_MANAGER", None)
    monkeypatch.setattr(app_module, "PUBSUB_GADGET_EVENT_CHUNK_SIZE", 2)
    monkeypatch.setattr(app_module, "_get_pubsub_subscription_qids", fake_get_pubsub_subscription_qids)
    monkeypatch.setattr(app_module, "_pubsub_event_batch_delay", lambda _poll_seconds: 0.25)
    monkeypatch.setattr(app_module, "_sleep_or_shutdown", fake_sleep_or_shutdown)
    monkeypatch.setattr(app_module, "_record_badge_served", fake_record_badge_served)

    messages = [
        message
        async for message in routes_api._pubsub_event_stream(
            "gadget",
            "sub-1",
            FakeRequest(),
        )
    ]

    assert queried_batches == [["Q1", "Q2"], ["Q3"]]
    assert sleep_delays == [0.25, 0.25]
    summary_qids = [
        json.loads(message.removeprefix("data: ").strip())["qid"]
        for message in messages
        if '"event": "summary_change"' in message
    ]
    assert summary_qids == ["Q1", "Q2", "Q3"]


@pytest.mark.asyncio
async def test_oversized_subscription_rejected_before_parsing():
    request = SimpleNamespace(headers={"content-length": str(routes_api.MAX_SUBSCRIPTION_BYTES + 1)})
    with pytest.raises(HTTPException) as exc:
        await routes_api.api_subscribe(request)
    assert exc.value.status_code == 413


@pytest.mark.asyncio
async def test_subscription_limit_counts_both_input_lists(monkeypatch):
    monkeypatch.setattr(routes_api, "MAX_SUBSCRIPTION_ITEMS", 1)

    class FakeRequest:
        headers = {"content-type": "application/json"}

        async def json(self):
            # Q1 (universe), Q2 (Earth)
            return {"qids": ["Q1"], "items": [{"qid": "Q2"}]}

    with pytest.raises(HTTPException) as exc:
        await routes_api.api_subscribe(FakeRequest())
    assert exc.value.status_code == 413


@pytest.mark.asyncio
async def test_subscribe_queues_incomplete_cached_items(monkeypatch):
    calls: list[tuple[str, list[str]]] = []

    class FakeRequest:
        headers = {"content-type": "application/json"}

        async def json(self):
            return {"items": [{"qid": "Q42", "reason": "page"}]}

        async def body(self):
            return b""

    async def fake_store(subscription_id, qids, wanted_fields=None, change_fields=None):
        calls.append((subscription_id, list(qids)))

    monkeypatch.setattr(app_module, "_store_pubsub_subscription_qids", fake_store)

    payload = await routes_api.api_subscribe(FakeRequest())

    assert payload["subscription_id"]
    assert payload["reevaluate"] is True
    assert calls == [(payload["subscription_id"], ["Q42"])]


@pytest.mark.asyncio
async def test_subscribe_includes_complete_cached_items_in_subscription(monkeypatch):
    calls: list[tuple[str, list[str]]] = []

    class FakeRequest:
        headers = {"content-type": "application/json"}

        async def json(self):
            return {"items": [{"qid": "Q42", "reason": "page"}], "session_id": "sub-1"}

        async def body(self):
            return b""

    async def fake_store(subscription_id, qids, wanted_fields=None, change_fields=None):
        calls.append((subscription_id, list(qids)))

    monkeypatch.setattr(app_module, "_store_pubsub_subscription_qids", fake_store)

    payload = await routes_api.api_subscribe(FakeRequest())

    assert payload["subscription_id"] == "sub-1"
    assert payload["reevaluate"] is True
    assert calls == [("sub-1", ["Q42"])]


@pytest.mark.asyncio
async def test_subscribe_uses_batch_enqueue_when_available(monkeypatch):
    calls: list[tuple[str, list[str]]] = []

    class FakeRequest:
        headers = {"content-type": "application/json"}

        async def json(self):
            return {"items": [{"qid": "Q42", "reason": "page"}, {"qid": "Q99", "reason": "create"}]}

        async def body(self):
            return b""

    async def fake_store(subscription_id, qids, wanted_fields=None, change_fields=None):
        calls.append((subscription_id, list(qids)))

    monkeypatch.setattr(app_module, "_store_pubsub_subscription_qids", fake_store)

    payload = await routes_api.api_subscribe(FakeRequest())

    assert payload["subscription_id"]
    assert payload["reevaluate"] is True
    assert calls == [(payload["subscription_id"], ["Q42", "Q99"])]


@pytest.mark.asyncio
async def test_subscribe_rejects_unknown_fields():
    class FakeRequest:
        headers = {"content-type": "application/json"}

        async def json(self):
            return {
                "items": [{"qid": "Q42", "reason": "page"}],
                "wanted_fields": ["overall", "not_a_field"],
            }

        async def body(self):
            return b""

    with pytest.raises(HTTPException) as excinfo:
        await routes_api.api_subscribe(FakeRequest())

    assert excinfo.value.status_code == 400
    assert "unknown fields" in excinfo.value.detail
    assert "not_a_field" in excinfo.value.detail


@pytest.mark.asyncio
@pytest.mark.parametrize("wanted", [
    ("creator", "creation_time", "overall"),
    ("overall",),
    ("overall", "content_stale"),
])
async def test_pubsub_event_stream_emits_selected_fields(monkeypatch, wanted):
    stale = True
    report = "content_stale" in wanted
    calls: list[str] = []

    class FakeSession:
        async def replace(self, qids):
            calls.append(f"replace:{','.join(qids)}")

        async def close(self):
            calls.append("session_closed")

    class FakeManager:
        def create_session(self):
            calls.append("create_session")
            return FakeSession()

        async def close(self):
            calls.append("manager_closed")

    class FakeInterest:
        async def create_interest_lease(self, **kwargs):
            calls.append(f"create_interest_lease:{kwargs['owner_id']}:{kwargs['lease_id']}")
            return None

        async def create_interest_manager(self, **kwargs):
            calls.append(f"create_interest_manager:{kwargs['worker_id']}")
            return FakeManager()

    class FakePubsub:
        async def create_interest_lease(self, **kwargs):
            return None

        async def refresh_interest_lease(self, **kwargs):
            return None

        async def create_pubsub_lease(self, **kwargs):
            return None

        async def refresh_pubsub_lease(self, **kwargs):
            return None

    class FakeCache:
        pubsub = FakePubsub()
        interest = FakeInterest()

        async def get_subscription_snapshots(self, qids):
            assert qids == ["Q42"]
            return {
                "Q42": SimpleNamespace(
                    evaluation=fake_result,
                    content_stale=stale,
                    creator="Alice",
                    creation_time=123,
                )
            }

    fake_result = EvaluationResult(qid="Q42", content_last_revid=123, has_claims_count=1)

    if report:
        fake_result.set(NotabilityCriterion.N3_INLINKS, NotabilityLevel.UNKNOWN)

    built = []
    build = app_module._badge_payload

    def count_badges(*args, **kwargs):
        built.append(True)
        return build(*args, **kwargs)

    monkeypatch.setattr(app_module, "_badge_payload", count_badges)

    async def fake_sleep_or_shutdown(seconds):
        nonlocal stale
        if stale:
            stale = False
            return False
        if fake_result.n3_inlinks == NotabilityLevel.STRONG:
            return True
        fake_result.set(NotabilityCriterion.N3_INLINKS, NotabilityLevel.STRONG)
        return False

    async def fake_get_pubsub_subscription_qids(session_id):
        return ["Q42"], wanted, wanted if report else ("overall",)  # Douglas Adams

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(app_module, "SHUTDOWN_EVENT", None)
    monkeypatch.setattr(app_module, "WEB_INTEREST_MANAGER", None)
    monkeypatch.setattr(app_module, "_get_pubsub_subscription_qids", fake_get_pubsub_subscription_qids)
    monkeypatch.setattr(app_module, "_sleep_or_shutdown", fake_sleep_or_shutdown)

    messages = [
        message
        async for message in routes_api._pubsub_event_stream(
            "gadget",
            "sub-1",
            FakeRequest(),
            after_event_id=0,
        )
    ]

    assert messages[0] == 'data: {"event": "primed", "owner_id": "gadget", "session_id": "sub-1", "qid_count": 1}\n\n'
    assert messages[1] == 'data: {"event": "primed_count", "owner_id": "gadget", "session_id": "sub-1", "qid_count": 1}\n\n'
    payloads = [
        json.loads(message.removeprefix("data: ").strip())
        for message in messages
        if '"event": "summary_change"' in message
    ]
    expected = ["unknown", "unknown", "strong"] if report else ["none", "strong"]
    assert [payload["overall"] for payload in payloads] == expected
    if report:
        assert [payload["content_stale"] for payload in payloads] == [True, False, False]
    assert all(set(payload) == {"event", "event_id", "qid", *wanted} for payload in payloads)
    assert len(built) == (2 if "creator" in wanted else 0)
    assert all("levels" not in payload for payload in payloads)
    assert "create_interest_manager:web" in calls
    assert "create_interest_lease:gadget:sub-1" not in calls


@pytest.mark.asyncio
async def test_event_stream_exits_for_disconnected_request(monkeypatch):
    class FakeCache:
        async def get_many(self, qids):
            raise AssertionError("disconnected streams should not read the cache")

        async def get_creation_metadata_many(self, qids):
            raise AssertionError("disconnected streams should not read metadata")

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(app_module, "SHUTDOWN_EVENT", None)

    messages = [
        message
        async for message in _subscription_event_stream(
            "sub",
            {"Q42"},
            FakeRequest(disconnected=True),
        )
    ]

    assert messages == []


@pytest.mark.asyncio
async def test_event_stream_stops_when_shutdown_sleep_wakes(monkeypatch):
    class FakeCache:
        async def get_subscription_snapshots(self, qids):
            return {}

    async def fake_sleep_or_shutdown(seconds):
        return True

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(app_module, "SHUTDOWN_EVENT", None)
    monkeypatch.setattr(app_module, "_sleep_or_shutdown", fake_sleep_or_shutdown)

    messages = [
        message
        async for message in _subscription_event_stream(
            "sub",
            {"Q42"},
            FakeRequest(),
        )
    ]

    assert messages == ['data: {"event": "keepalive"}\n\n']


@pytest.mark.asyncio
async def test_event_stream_sends_stream_end_at_lifetime_limit(monkeypatch):
    class FakeCache:
        async def get_many(self, qids):
            raise AssertionError("expired streams should not read the cache")

        async def get_creation_metadata_many(self, qids):
            raise AssertionError("expired streams should not read metadata")

    monkeypatch.setattr(app_module, "CACHE", FakeCache())
    monkeypatch.setattr(app_module, "SHUTDOWN_EVENT", None)
    monkeypatch.setattr(app_module, "SSE_STREAM_MAX_SECONDS", 0)

    messages = [
        message
        async for message in _subscription_event_stream(
            "sub",
            {"Q42"},
            FakeRequest(),
        )
    ]

    assert messages == ['data: {"event": "stream_end"}\n\n']
