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
    text = value.strip().replace(r"\_", "_")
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


def _dashboard_roster(course: dict[str, Any]) -> tuple[list[str], list[str]]:
    users = course.get("users")
    if not isinstance(users, list):
        raise OutreachError("The Outreach API returned an unexpected response.")

    roles: dict[str, int] = {}
    for user in users:
        if not isinstance(user, dict):
            continue
        username, role = user.get("username"), user.get("role")
        if isinstance(username, str) and username.strip() and type(role) is int and role >= 0:
            username = username.strip()
            roles[username] = max(role, roles.get(username, 0))
    # The Toolforge roster API treats role 0 as participant and higher roles as facilitators.
    participants = [username for username, role in roles.items() if role == 0]
    facilitators = [username for username, role in roles.items() if role >= 1]
    return participants, facilitators


def _event_dates(course: dict[str, Any]) -> tuple[str | None, str | None]:
    timeline_start = course.get("timeline_start")
    timeline_end = course.get("timeline_end")
    start = timeline_start or course.get("start")
    end = timeline_end or course.get("end")
    return (
        start if isinstance(start, str) and start.strip() else None,
        end if isinstance(end, str) and end.strip() else None,
    )


async def _outreach_payload(
    client: httpx.AsyncClient, api_url: str, dashboard_url: str
) -> tuple[dict[str, Any], bool]:
    try:
        response = await client.get(api_url, params={"enrich": "true"})
        used_dashboard = response.status_code >= 500
        if used_dashboard:
            response = await client.get(dashboard_url)
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise OutreachError(f"Outreach API returned HTTP {exc.response.status_code}.") from exc
    except httpx.HTTPError as exc:
        raise OutreachError("The Outreach API request failed.") from exc

    try:
        payload = response.json()
    except ValueError as exc:
        raise OutreachError("The Outreach API returned invalid JSON.") from exc
    if used_dashboard and isinstance(payload, dict):
        payload = payload.get("course")
    if not isinstance(payload, dict):
        raise OutreachError("The Outreach API returned an unexpected response.")
    return payload, used_dashboard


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
    source_url = outreach_course_url(school, title_slug)

    async with client_factory(
        timeout=OUTREACH_TIMEOUT_SECONDS,
        headers=headers,
        follow_redirects=True,
    ) as client:
        results = await asyncio.gather(
            _outreach_payload(client, course_url, f"{source_url}/course.json"),
            _outreach_payload(client, users_url, f"{source_url}/users.json"),
            return_exceptions=True,
        )
    course_result, roster_result = results
    if isinstance(course_result, BaseException):
        raise course_result
    if isinstance(roster_result, BaseException):
        raise roster_result
    course, _ = course_result
    users, used_dashboard_roster = roster_result

    if used_dashboard_roster:
        participants, facilitators = _dashboard_roster(users)
    else:
        participants = _dedupe(_usernames(users, "participants"))
        facilitators = _dedupe(_usernames(users, "facilitators"))
    start, end = _event_dates(course)
    return {
        "source_url": source_url,
        "school": school,
        "title_slug": title_slug,
        "title": course.get("title") or title_slug.replace("_", " "),
        "start": start,
        "end": end,
        "participants": participants,
        "facilitators": facilitators,
        "editors": _dedupe(participants + facilitators),
    }


async def instructor_events(username: str) -> list[dict[str, str]]:
    username = username.strip().replace("_", " ")
    if not username or username in {".", ".."}:
        raise OutreachInputError("Enter an instructor username.")
    async with httpx.AsyncClient(
        timeout=OUTREACH_TIMEOUT_SECONDS, headers={"User-Agent": OUTREACH_USER_AGENT},
        follow_redirects=True,
    ) as client:
        try:
            response = await client.get(f"{OUTREACH_API_BASE_URL}/api/users/{quote(username, safe='')}")
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise OutreachError("Could not load Outreach enrollments.") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("courses"), list):
        raise OutreachError("Unexpected Outreach enrollment response.")

    events = {}
    for course in payload["courses"]:
        if not isinstance(course, dict) or str(course.get("user_role")).casefold() != "instructor":
            continue
        slug = course.get("course_slug")
        if isinstance(slug, str) and slug:
            events[slug] = {"slug": slug, "title": course.get("course_title") or slug}
    return list(events.values())


def parse_campaign_slug(value: str) -> str:
    try:
        parsed = urlsplit(value.strip())
    except ValueError as exc:
        raise OutreachInputError("Invalid campaign URL.") from exc
    parts = parsed.path.strip("/").split("/")
    if (parsed.scheme != "https" or parsed.netloc.lower() != OUTREACH_DASHBOARD_HOST
            or parts[0] != "campaigns" or len(parts) not in (2, 3)
            or (len(parts) == 3 and parts[2] != "programs")):
        raise OutreachInputError("Enter an Outreach Dashboard campaign or programs URL.")
    slug = unquote(parts[1])
    if not slug.strip() or slug in (".", "..") or "/" in slug or "\\" in slug:
        raise OutreachInputError("Invalid campaign slug.")
    return slug


async def campaign_events(url: str) -> dict[str, Any]:
    slug = parse_campaign_slug(url)
    path = f"/campaigns/{quote(slug, safe='')}"
    async with httpx.AsyncClient(
        timeout=OUTREACH_TIMEOUT_SECONDS, headers={"User-Agent": OUTREACH_USER_AGENT},
    ) as client:
        try:
            response = await client.get(f"{OUTREACH_API_BASE_URL}/api{path}/courses")
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise OutreachError("Could not load the campaign programs.") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("courses"), list):
        raise OutreachError("Unexpected Outreach campaign response.")
    return {
        "title": payload.get("title") or slug,
        "source_url": f"https://{OUTREACH_DASHBOARD_HOST}{path}/programs",
        "events": payload["courses"],
    }
