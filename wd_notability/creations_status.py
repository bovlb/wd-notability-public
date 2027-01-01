from __future__ import annotations

from wd_notability.models import EvaluationResult, NotabilityLevel


def has_positive_evidence(*levels: int) -> bool:
    return any(level not in (NotabilityLevel.NONE, NotabilityLevel.UNKNOWN) for level in levels)


def creator_status_bucket(result: EvaluationResult) -> str:
    level = result.n
    return creation_bucket(
        level,
        positive=level == NotabilityLevel.UNKNOWN and has_positive_evidence(
            result.n1, result.n2a, result.n2b, result.n3_inlinks,
            result.n3_osm, result.n3_wikisub, result.n3_sdc,
        ),
        deleted=result.is_deleted, redirect=result.is_redirect,
        empty=(result.content_last_revid is not None
               and result.has_sitelinks_count == 0 and result.has_claims_count == 0),
    )


def creation_bucket(level: NotabilityLevel, *, positive: bool, deleted: bool, redirect: bool, empty: bool) -> str:
    if deleted:
        return "deleted"
    if redirect:
        return "redirect"
    if level == NotabilityLevel.UNKNOWN and positive:
        return "not_at_risk"
    if empty and level == NotabilityLevel.NONE:
        return "empty"
    return level.name.lower()


def creator_needs_attention(bucket: str) -> bool:
    return bucket in {
        "not_at_risk",
        "weak",
        "unknown",
        "empty",
        "none",
        "partial_weak",
        "partial_strong",
        "redirect",
        "deleted",
    }
