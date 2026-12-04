from __future__ import annotations

import asyncio
import os
from collections.abc import Callable
from typing import Any
from urllib.parse import quote, unquote, urlsplit

import httpx


OUTREACH_API_BASE_URL = os.getenv(
    "WD_NOTABILITY_OUTREACH_API_BASE_URL",
    "https://outreach.toolforge.org",
).rstrip("/")
OUTREACH_DASHBOARD_HOST = "outreachdashboard.wmflabs.org"
OUTREACH_TIMEOUT_SECONDS = float(
    os.getenv("WD_NOTABILITY_OUTREACH_TIMEOUT_SECONDS", "15")
)
OUTREACH_USER_AGENT = "wd-notability/1.0 (Outreach event reports)"


class OutreachError(RuntimeError):
    """Raised when an Outreach event cannot be resolved."""


class OutreachInputError(OutreachError):
    """Raised when the supplied URL is not a supported Outreach URL."""


def parse_outreach_course_reference(value: str) -> tuple[str, str]:
    """Extract school and title slug from a URL or composite reference."""
    text = value.strip()
    if not text:
        raise OutreachInputError("Enter an Outreach Dashboard course URL or school/title.")

    if "://" not in text:
        reference = text.strip("/")
        parts = reference.split("/", 1)
        if len(parts) != 2 or not all(parts):
            raise OutreachInputError("Use a course URL or school/title.")
        school, title_slug = (unquote(part) for part in parts)
        return school, title_slug

    try:
        parsed = urlsplit(text)
    except ValueError as exc:
        raise OutreachInputError("The Outreach URL is not valid.") from exc

    if parsed.scheme != "https" or parsed.hostname != OUTREACH_DASHBOARD_HOST:
        raise OutreachInputError(f"Use an https://{OUTREACH_DASHBOARD_HOST}/courses/... URL.")

    segments = [unquote(segment) for segment in parsed.path.split("/") if segment]
    if len(segments) != 3 or segments[0] != "courses":
        raise OutreachInputError("The URL must contain /courses/{school}/{title_slug}.")

    school, title_slug = segments[1:]
    if not school or not title_slug:
        raise OutreachInputError("The Outreach URL is missing its school or title slug.")
    return school, title_slug


def outreach_course_url(school: str, title_slug: str) -> str:
    return (
        f"https://{OUTREACH_DASHBOARD_HOST}/courses/"
        f"{quote(school, safe='')}/{quote(title_slug, safe='')}"
    )


def _usernames(payload: Any, key: str) -> list[str]:
    values = payload.get(key, []) if isinstance(payload, dict) else []
    if not isinstance(values, list):
        return []
    result: list[str] = []
    for item in values:
        username = item.get("username") if isinstance(item, dict) else None
        if isinstance(username, str) and username.strip():
            result.append(username.strip())
    return result


def _dedupe(values: list[str]) -> list[str]:
    return list(dict.fromkeys(values))


def _event_dates(course: dict[str, Any]) -> tuple[str | None, str | None]:
    timeline_start = course.get("timeline_start")
    timeline_end = course.get("timeline_end")
    start = timeline_start or course.get("start")
    end = timeline_end or course.get("end")
    return (
        start if isinstance(start, str) and start.strip() else None,
        end if isinstance(end, str) and end.strip() else None,
    )


async def resolve_outreach_event(
    url: str,
    *,
    client_factory: Callable[..., httpx.AsyncClient] = httpx.AsyncClient,
) -> dict[str, Any]:
    school, title_slug = parse_outreach_course_reference(url)
    encoded_school = quote(school, safe="")
    encoded_title_slug = quote(title_slug, safe="")
    course_url = (
        f"{OUTREACH_API_BASE_URL}/api/courses/{encoded_school}/{encoded_title_slug}"
    )
    users_url = f"{course_url}/users"
    headers = {"User-Agent": OUTREACH_USER_AGENT}

    async with client_factory(
        timeout=OUTREACH_TIMEOUT_SECONDS,
        headers=headers,
        follow_redirects=True,
    ) as client:
        try:
            course_response, users_response = await asyncio.gather(
                client.get(course_url, params={"enrich": "true"}),
                client.get(users_url, params={"enrich": "true"}),
            )
        except httpx.HTTPError as exc:
            raise OutreachError("The Outreach API request failed.") from exc

    for response in (course_response, users_response):
        if response.status_code >= 400:
            raise OutreachError(
                f"Outreach API returned HTTP {response.status_code}."
            )
        try:
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise OutreachError("The Outreach API request failed.") from exc

    try:
        course = course_response.json()
        users = users_response.json()
    except ValueError as exc:
        raise OutreachError("The Outreach API returned invalid JSON.") from exc
    if not isinstance(course, dict) or not isinstance(users, dict):
        raise OutreachError("The Outreach API returned an unexpected response.")

    participants = _dedupe(_usernames(users, "participants"))
    facilitators = _dedupe(_usernames(users, "facilitators"))
    start, end = _event_dates(course)
    return {
        "source_url": outreach_course_url(school, title_slug),
        "school": school,
        "title_slug": title_slug,
        "title": course.get("title") or title_slug.replace("_", " "),
        "start": start,
        "end": end,
        "participants": participants,
        "facilitators": facilitators,
        "editors": _dedupe(participants + facilitators),
    }
