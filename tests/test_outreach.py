from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
import pytest

from wd_notability.outreach import (
    OutreachError,
    parse_outreach_course_reference,
    resolve_outreach_event,
)
from wd_notability.web.outreach_event import render_outreach_event_html


def _response(url: str, payload: object) -> httpx.Response:
    return httpx.Response(200, json=payload, request=httpx.Request("GET", url))


def test_outreach_event_handoff_uses_quality_sort() -> None:
    script = Path("server/static/outreach-event.js").read_text(encoding="utf-8")

    assert 'query.set("bucket_sort", "strong_rate_asc");' in script
    assert "showSourceLink(urlInput.value);" in script
    html = render_outreach_event_html().body.decode("utf-8")
    assert 'id="source-link"' in html
    assert '<a href="/user">User report</a>' in html


class FakeClient:
    def __init__(self, responses: list[httpx.Response]) -> None:
        self.responses = responses
        self.calls: list[tuple[str, dict[str, str]]] = []

    async def __aenter__(self) -> "FakeClient":
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        return None

    async def get(self, url: str, params: dict[str, str] | None = None) -> httpx.Response:
        self.calls.append((url, params or {}))
        await asyncio.sleep(0)
        return self.responses.pop(0)


@pytest.mark.parametrize(
    "reference",
    [
        "https://outreachdashboard.wmflabs.org/courses/"
        "Wikimedia_Community_User_Group_South_Sudan/"
        "Wiki_Loves_Sport_2026_in_South_Sudan_(Fall_2026)?tab=users#top",
        "Wikimedia_Community_User_Group_South_Sudan/"
        "Wiki_Loves_Sport_2026_in_South_Sudan_(Fall_2026)",
    ],
)
def test_parse_outreach_course_reference_extracts_composite_reference(reference: str) -> None:
    school, title_slug = parse_outreach_course_reference(reference)

    assert school == "Wikimedia_Community_User_Group_South_Sudan"
    assert title_slug == "Wiki_Loves_Sport_2026_in_South_Sudan_(Fall_2026)"


@pytest.mark.parametrize(
    "url",
    [
        "",
        "https://example.org/courses/school/title",
        "https://outreachdashboard.wmflabs.org/course/school/title",
        "https://outreachdashboard.wmflabs.org/courses/school",
    ],
)
def test_parse_outreach_course_reference_rejects_unsupported_values(url: str) -> None:
    with pytest.raises(OutreachError):
        parse_outreach_course_reference(url)


@pytest.mark.asyncio
async def test_resolve_outreach_event_combines_users_and_prefers_timeline_dates(monkeypatch) -> None:
    client = FakeClient(
        [
            _response(
                "https://outreach.toolforge.org/course",
                {
                    "title": "Example event",
                    "start": "2026-01-01T00:00:00Z",
                    "end": "2026-01-31T00:00:00Z",
                    "timeline_start": "2026-01-10T00:00:00Z",
                    "timeline_end": "2026-01-20T00:00:00Z",
                },
            ),
            _response(
                "https://outreach.toolforge.org/users",
                {
                    "participants": [{"username": "Participant"}, {"username": "Shared"}],
                    "facilitators": [{"username": "Facilitator"}, {"username": "Shared"}],
                },
            ),
        ]
    )

    monkeypatch.setattr(
        "wd_notability.outreach.OUTREACH_API_BASE_URL",
        "https://outreach.toolforge.org",
    )
    payload = await resolve_outreach_event(
        "school/title",
        client_factory=lambda **kwargs: client,
    )

    assert payload["title"] == "Example event"
    assert payload["source_url"] == "https://outreachdashboard.wmflabs.org/courses/school/title"
    assert payload["start"] == "2026-01-10T00:00:00Z"
    assert payload["end"] == "2026-01-20T00:00:00Z"
    assert payload["participants"] == ["Participant", "Shared"]
    assert payload["facilitators"] == ["Facilitator", "Shared"]
    assert payload["editors"] == ["Participant", "Shared", "Facilitator"]
    assert client.calls[0][1] == {"enrich": "true"}
    assert client.calls[1][1] == {"enrich": "true"}


@pytest.mark.asyncio
async def test_resolve_outreach_event_uses_dashboard_metadata_on_api_server_error(monkeypatch) -> None:
    slug = "Cristal/Formation_Wikidata_-_Cristal"
    source_url = f"https://outreachdashboard.wmflabs.org/courses/{slug}"
    api_url = f"https://outreach.toolforge.org/api/courses/{slug}"
    client = FakeClient(
        [
            httpx.Response(500, request=httpx.Request("GET", api_url)),
            _response(
                f"{api_url}/users",
                {
                    "participants": [{"username": "Participant"}],
                    "facilitators": [{"username": "Facilitator"}],
                },
            ),
            _response(
                f"{source_url}/course.json",
                {
                    "course": {
                        "title": "Formation Wikidata - Cristal",
                        "timeline_start": "2026-01-10",
                        "timeline_end": "2026-01-20",
                    },
                },
            ),
        ]
    )
    monkeypatch.setattr(
        "wd_notability.outreach.OUTREACH_API_BASE_URL",
        "https://outreach.toolforge.org",
    )

    payload = await resolve_outreach_event(
        f"{source_url}/",
        client_factory=lambda **kwargs: client,
    )

    assert client.calls == [
        (api_url, {"enrich": "true"}),
        (f"{api_url}/users", {"enrich": "true"}),
        (f"{source_url}/course.json", {}),
    ]
    assert payload["source_url"] == source_url
    assert payload["title"] == "Formation Wikidata - Cristal"
    assert payload["start"] == "2026-01-10"
    assert payload["end"] == "2026-01-20"
    assert payload["participants"] == ["Participant"]
    assert payload["facilitators"] == ["Facilitator"]


@pytest.mark.asyncio
async def test_resolve_outreach_event_uses_dashboard_roster_for_escaped_slug(monkeypatch) -> None:
    reference = (
        r"Ohio_University/OHIO_Art_and_Feminism_2027\_-\_Hand_Papermaking"
        r"_and_Textile_Art\_(March_2027)"
    )
    slug = (
        "Ohio_University/OHIO_Art_and_Feminism_2027_-_Hand_Papermaking"
        "_and_Textile_Art_%28March_2027%29"
    )
    api_base = "https://outreach.toolforge.org"
    api_url = f"{api_base}/api/courses/{slug}"
    source_url = f"https://outreachdashboard.wmflabs.org/courses/{slug}"
    client = FakeClient(
        [
            _response(api_url, {"title": "Ohio Art and Feminism", "start": "2027-02-01"}),
            httpx.Response(500, request=httpx.Request("GET", f"{api_url}/users")),
            _response(
                f"{source_url}/users.json",
                {
                    "course": {
                        "users": [
                            {"username": "Participant", "role": 0},
                            {"username": "Organizer", "role": 0},
                            {"username": "Organizer", "role": 1},
                            {"username": "Staff", "role": 2},
                        ],
                    },
                },
            ),
        ]
    )
    monkeypatch.setattr("wd_notability.outreach.OUTREACH_API_BASE_URL", api_base)

    payload = await resolve_outreach_event(
        reference,
        client_factory=lambda **kwargs: client,
    )

    assert client.calls == [
        (api_url, {"enrich": "true"}),
        (f"{api_url}/users", {"enrich": "true"}),
        (f"{source_url}/users.json", {}),
    ]
    assert payload["source_url"] == source_url
    assert payload["start"] == "2027-02-01"
    assert payload["participants"] == ["Participant"]
    assert payload["facilitators"] == ["Organizer", "Staff"]
    assert payload["editors"] == ["Participant", "Organizer", "Staff"]
