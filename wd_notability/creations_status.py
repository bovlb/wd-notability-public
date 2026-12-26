from __future__ import annotations

from wd_notability.models import EvaluationResult, NotabilityLevel


def creator_status_bucket(result: EvaluationResult) -> str:
    return creation_bucket(
        result.n, deleted=result.is_deleted, redirect=result.is_redirect,
        empty=(result.content_last_revid is not None
               and result.has_sitelinks_count == 0 and result.has_claims_count == 0),
    )


def creation_bucket(level: NotabilityLevel, *, deleted: bool, redirect: bool, empty: bool) -> str:
    if deleted:
        return "deleted"
    if redirect:
        return "redirect"
    if level == NotabilityLevel.STRONG:
        return "strong"
    if empty:
        return "empty"
    return level.name.lower()


def creator_needs_attention(bucket: str) -> bool:
    return bucket in {
        "weak",
        "unknown",
        "empty",
        "none",
        "partial_weak",
        "partial_strong",
        "redirect",
        "deleted",
    }
