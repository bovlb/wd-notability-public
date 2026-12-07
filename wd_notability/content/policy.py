from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from wd_notability import cache_state
from wd_notability.jsonc import strip_jsonc_comments_and_trailing_commas
from wd_notability.lookup_cache import lookup_cache
from wd_notability.wikidata_api import WIKIDATA_API_URL, content_wikidata_session

logger = logging.getLogger(__name__)

CONTENT_POLICY_PAGE_TITLE = os.getenv(
    "WD_NOTABILITY_CONTENT_POLICY_PAGE",
    "User:Bovlb/wd-notability/content-config.jsonc",
)
CONTENT_POLICY_REFRESH_SECONDS = float(
    os.getenv("WD_NOTABILITY_CONTENT_POLICY_REFRESH_SECONDS", "300")
)
_DEFAULT_LAST_MODIFIED = datetime.fromtimestamp(0, tz=UTC)


def _normalize_text_list(value: object, *, field_name: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ValueError(f"{field_name} must be a list")

    items: list[str] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str):
            raise ValueError(f"{field_name} entries must be strings")
        text = item.strip()
        if not text or text in seen:
            continue
        seen.add(text)
        items.append(text)
    return tuple(items)


def _normalize_qid(value: object, *, field_name: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    text = value.strip().upper()
    if not text.startswith("Q") or not text[1:].isdigit():
        raise ValueError(f"{field_name} must look like Q62589316")
    return text


def _merge_tuple(defaults: tuple[str, ...], payload: dict[str, Any], key: str) -> tuple[str, ...]:
    if key not in payload:
        return defaults
    return _normalize_text_list(payload[key], field_name=key)


@dataclass(frozen=True, slots=True)
class SourcesPolicyConfig:
    strong_identifier_property_qid: str
    strong_reference_properties: tuple[str, ...]
    weak_reference_properties: tuple[str, ...]
    other_strong_properties: tuple[str, ...]
    weak_properties: tuple[str, ...]

    @classmethod
    def defaults(cls) -> "SourcesPolicyConfig":
        return cls(
            strong_identifier_property_qid="Q62589316",
            strong_reference_properties=("P854", "P1065", "P1343"),
            weak_reference_properties=("P248", "P4656", "P2699"),
            other_strong_properties=("P973", "P854", "P1343"),
            weak_properties=("P856", "P1441"),
        )

    @classmethod
    def from_payload(
        cls,
        payload: dict[str, Any] | None,
    ) -> "SourcesPolicyConfig":
        defaults = cls.defaults()
        if payload is None:
            return defaults

        return cls(
            strong_identifier_property_qid=_normalize_qid(
                payload.get("strong_identifier_property_qid", defaults.strong_identifier_property_qid),
                field_name="sources.strong_identifier_property_qid",
            ),
            strong_reference_properties=_merge_tuple(
                defaults.strong_reference_properties,
                payload,
                "strong_reference_properties",
            ),
            weak_reference_properties=_merge_tuple(
                defaults.weak_reference_properties,
                payload,
                "weak_reference_properties",
            ),
            other_strong_properties=_merge_tuple(
                defaults.other_strong_properties,
                payload,
                "other_strong_properties",
            ),
            weak_properties=_merge_tuple(
                defaults.weak_properties,
                payload,
                "weak_properties",
            ),
        )


@dataclass(frozen=True, slots=True)
class IdentifiersPolicyConfig:
    online_account_property_qid: str
    authority_control_property_qid: str

    @classmethod
    def defaults(cls) -> "IdentifiersPolicyConfig":
        return cls(
            online_account_property_qid="Q105388954",  # online account identifier
            authority_control_property_qid="Q18614948",  # authority control
        )

    @classmethod
    def from_payload(
        cls,
        payload: dict[str, Any] | None,
    ) -> "IdentifiersPolicyConfig":
        defaults = cls.defaults()
        if payload is None:
            return defaults

        raw_property_qids = payload.get("identifier_property_qids")
        if raw_property_qids is None:
            return defaults
        if not isinstance(raw_property_qids, dict):
            raise ValueError(
                "identifiers.identifier_property_qids must be an object"
            )

        return cls(
            online_account_property_qid=_normalize_qid(
                raw_property_qids.get(
                    "online_account",
                    defaults.online_account_property_qid,
                ),
                field_name="identifiers.identifier_property_qids.online_account",
            ),
            authority_control_property_qid=_normalize_qid(
                raw_property_qids.get(
                    "authority_control",
                    defaults.authority_control_property_qid,
                ),
                field_name="identifiers.identifier_property_qids.authority_control",
            ),
        )


@dataclass(frozen=True, slots=True)
class ContentPolicyConfig:
    page_title: str
    revision_id: int | None
    last_modified: datetime
    sources: SourcesPolicyConfig
    identifiers: IdentifiersPolicyConfig

    @classmethod
    def defaults(cls) -> "ContentPolicyConfig":
        return cls(
            page_title=CONTENT_POLICY_PAGE_TITLE,
            revision_id=None,
            last_modified=_DEFAULT_LAST_MODIFIED,
            sources=SourcesPolicyConfig.defaults(),
            identifiers=IdentifiersPolicyConfig.defaults(),
        )

    @property
    def required_property_qids(self) -> tuple[str, ...]:
        return tuple(
            dict.fromkeys((
                self.identifiers.online_account_property_qid,
                self.identifiers.authority_control_property_qid,
                self.sources.strong_identifier_property_qid,
            ))
        )


@dataclass(frozen=True, slots=True)
class ContentPolicyLoadResult:
    config: ContentPolicyConfig
    fetched: bool
    refresh_performed: bool = False


_CONTENT_POLICY_CACHE: ContentPolicyLoadResult | None = None
_CONTENT_POLICY_CACHE_LOADED_AT: float = 0.0


def _parse_revision_timestamp(value: object) -> datetime:
    if not isinstance(value, str) or not value.strip():
        return _DEFAULT_LAST_MODIFIED

    text = value.strip()
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    timestamp = datetime.fromisoformat(text)
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=UTC)
    return timestamp.astimezone(UTC)


def _extract_revision_content(revision: dict[str, Any]) -> str | None:
    slots = revision.get("slots")
    if isinstance(slots, dict):
        main_slot = slots.get("main")
        if isinstance(main_slot, dict):
            content = main_slot.get("content")
            if isinstance(content, str):
                return content
            star_content = main_slot.get("*")
            if isinstance(star_content, str):
                return star_content

    content = revision.get("content")
    if isinstance(content, str):
        return content

    star_content = revision.get("*")
    if isinstance(star_content, str):
        return star_content
    return None


def _parse_policy_payload(raw_text: str) -> ContentPolicyConfig:
    payload = json.loads(strip_jsonc_comments_and_trailing_commas(raw_text))
    if not isinstance(payload, dict):
        raise ValueError("Policy root must be a JSON object")

    raw_sources = payload.get("sources")
    if raw_sources is not None and not isinstance(raw_sources, dict):
        raise ValueError("sources must be an object")
    raw_identifiers = payload.get("identifiers")
    if raw_identifiers is not None and not isinstance(raw_identifiers, dict):
        raise ValueError("identifiers must be an object")

    defaults = ContentPolicyConfig.defaults()
    sources = SourcesPolicyConfig.from_payload(raw_sources)
    identifiers = IdentifiersPolicyConfig.from_payload(raw_identifiers)

    revision_id = payload.get("revision_id")
    if revision_id is None:
        revision_int = None
    elif isinstance(revision_id, int):
        revision_int = revision_id
    elif isinstance(revision_id, str) and revision_id.isdigit():
        revision_int = int(revision_id)
    else:
        raise ValueError("revision_id must be an integer if present")

    last_modified = payload.get("last_modified")
    if last_modified is None:
        timestamp = defaults.last_modified
    elif isinstance(last_modified, str):
        timestamp = _parse_revision_timestamp(last_modified)
    else:
        raise ValueError("last_modified must be an ISO-8601 string if present")

    page_title = payload.get("page_title", defaults.page_title)
    if not isinstance(page_title, str) or not page_title.strip():
        raise ValueError("page_title must be a non-empty string if present")

    return ContentPolicyConfig(
        page_title=page_title.strip(),
        revision_id=revision_int,
        last_modified=timestamp,
        sources=sources,
        identifiers=identifiers,
    )


async def _fetch_remote_policy() -> ContentPolicyConfig:
    logger.info("Fetching content policy page %s", CONTENT_POLICY_PAGE_TITLE)
    response, _timings = await content_wikidata_session.get_with_timings(
        WIKIDATA_API_URL,
        params={
            "action": "query",
            "titles": CONTENT_POLICY_PAGE_TITLE,
            "prop": "revisions",
            "rvslots": "main",
            "rvprop": "ids|timestamp|content|contentmodel",
            "format": "json",
        },
    )
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise ValueError("Unexpected content-policy API payload")

    query = payload.get("query")
    if not isinstance(query, dict):
        raise ValueError("Missing query payload from content-policy response")
    pages = query.get("pages")
    if not isinstance(pages, dict) or not pages:
        raise ValueError("Missing page payload from content-policy response")

    page = next(iter(pages.values()))
    if not isinstance(page, dict):
        raise ValueError("Unexpected page payload from content-policy response")
    if int(page.get("missing", 0) or 0):
        raise ValueError(f"Content policy page not found: {CONTENT_POLICY_PAGE_TITLE}")

    revisions = page.get("revisions")
    if not isinstance(revisions, list) or not revisions:
        raise ValueError(f"No revisions returned for {CONTENT_POLICY_PAGE_TITLE}")

    revision = revisions[0]
    if not isinstance(revision, dict):
        raise ValueError("Unexpected revision payload from content-policy response")

    raw_content = _extract_revision_content(revision)
    if raw_content is None:
        raise ValueError("Content policy revision did not include content")

    config = _parse_policy_payload(raw_content)
    revision_id = revision.get("revid")
    if isinstance(revision_id, int):
        revision_int = revision_id
    elif isinstance(revision_id, str) and revision_id.isdigit():
        revision_int = int(revision_id)
    else:
        revision_int = None

    timestamp = _parse_revision_timestamp(revision.get("timestamp"))
    config = ContentPolicyConfig(
        page_title=config.page_title,
        revision_id=revision_int,
        last_modified=timestamp,
        sources=config.sources,
        identifiers=config.identifiers,
    )
    logger.info(
        "Loaded content policy page %s rev=%s last_modified=%s",
        config.page_title,
        config.revision_id if config.revision_id is not None else "unknown",
        config.last_modified.isoformat().replace("+00:00", "Z"),
    )
    return config


async def load_content_policy_config(*, force: bool = False) -> ContentPolicyLoadResult:
    global _CONTENT_POLICY_CACHE
    global _CONTENT_POLICY_CACHE_LOADED_AT

    now = time.monotonic()
    cached = _CONTENT_POLICY_CACHE
    if (
        cached is not None
        and not force
        and now - _CONTENT_POLICY_CACHE_LOADED_AT < CONTENT_POLICY_REFRESH_SECONDS
    ):
        return ContentPolicyLoadResult(
            config=cached.config,
            fetched=cached.fetched,
            refresh_performed=False,
        )

    try:
        config = await _fetch_remote_policy()
        result = ContentPolicyLoadResult(
            config=config,
            fetched=True,
            refresh_performed=True,
        )
        _CONTENT_POLICY_CACHE = result
        _CONTENT_POLICY_CACHE_LOADED_AT = now
        return result
    except Exception as exc:  # noqa: BLE001
        if cached is not None:
            logger.warning(
                "Falling back to cached content policy after Wikidata fetch failure: %s",
                exc,
            )
            _CONTENT_POLICY_CACHE_LOADED_AT = now
            return ContentPolicyLoadResult(
                config=cached.config,
                fetched=cached.fetched,
                refresh_performed=True,
            )

        logger.warning(
            "Falling back to built-in content policy after Wikidata fetch failure: %s",
            exc,
        )
        fallback = ContentPolicyLoadResult(
            config=ContentPolicyConfig.defaults(),
            fetched=False,
            refresh_performed=True,
        )
        _CONTENT_POLICY_CACHE = fallback
        _CONTENT_POLICY_CACHE_LOADED_AT = now
        return fallback


async def sync_content_policy_state(cache, *, force: bool = False) -> ContentPolicyConfig:
    result = await load_content_policy_config(force=force)
    if result.refresh_performed:
        try:
            namespace_sites, site_api_urls, property_qids = await asyncio.to_thread(
                lookup_cache.reload_snapshot,
            )
            logger.info(
                "Reloaded in-memory lookup snapshot: %s namespace site(s), "
                "%s site API URL(s), %s property QID(s)",
                namespace_sites,
                site_api_urls,
                property_qids,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "Keeping previous in-memory lookup snapshot after reload failure: %s",
                exc,
            )
    if result.fetched:
        await cache_state.set_content_policy_updated_at(cache, result.config.last_modified)
    return result.config
