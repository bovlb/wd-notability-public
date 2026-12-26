from __future__ import annotations

import re
from datetime import UTC, datetime


_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_RFC3339_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$"
)


def parse_api_datetime(value: str, *, field_name: str) -> datetime:
    """Parse a public API date without silently inventing a timezone."""
    text = value.strip()
    if not text:
        raise ValueError(f"{field_name} must not be blank")

    try:
        if _DATE_RE.fullmatch(text):
            return datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=UTC)
        if not _RFC3339_RE.fullmatch(text):
            raise ValueError
        parsed = datetime.fromisoformat(
            f"{text[:-1]}+00:00" if text.endswith("Z") else text
        )
    except ValueError as exc:
        raise ValueError(
            f"{field_name} must be YYYY-MM-DD or RFC3339 with an explicit timezone"
        ) from exc

    return parsed.astimezone(UTC)


def format_api_datetime(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
