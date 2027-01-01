from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import TYPE_CHECKING

from wd_notability.models import NotabilityCriterion, NotabilityLevel

if TYPE_CHECKING:
    from wd_notability.evaluation_cache import EvaluationCache


async def list_unknown_inlinks_qids(cache: "EvaluationCache", limit: int | None = None) -> list[str]:
    return await cache.list_unknown_inlinks_qids(limit=limit)


async def count_unknown_inlinks_qids(cache: "EvaluationCache") -> int:
    return await cache.count_unknown_inlinks_qids()


async def list_known_inlinks_refresh_candidates(
    cache: "EvaluationCache",
    limit: int | None = None,
) -> list[tuple[str, str, int]]:
    return await cache.list_known_inlinks_refresh_candidates(limit=limit)


async def count_known_inlinks_refresh_candidates(cache: "EvaluationCache") -> int:
    return await cache.count_known_inlinks_refresh_candidates()


async def upsert_inlinks_strong_many(
    cache: "EvaluationCache",
    qids: list[str | int],
    *,
    inlinks_last_evaluated: int,
    create_missing: bool = True,
) -> list[tuple[str, int]]:
    await cache.initialize()

    normalized: list[object] = []
    seen: set[str] = set()
    for qid in qids:
        qid_text = cache._normalize_qid(qid)
        if qid_text in seen:
            continue
        seen.add(qid_text)
        normalized.append(
            SimpleNamespace(
                qid=qid_text,
                n3_inlinks=int(NotabilityLevel.STRONG),
                inlinks_count=None,
                inlinks_last_evaluated=inlinks_last_evaluated,
            )
        )

    if not normalized:
        return []

    if not create_missing:
        existing = await cache.get_many([getattr(item, "qid") for item in normalized])
        normalized = [item for item in normalized if getattr(item, "qid") in existing]
        if not normalized:
            return []

    return await cache.upsert_inlinks_many(normalized)


async def upsert_inlinks_strong_rows(
    cache: "EvaluationCache",
    rows: list[tuple[str | int, int]],
    *,
    create_missing: bool = True,
) -> list[tuple[str, int]]:
    await cache.initialize()

    normalized: list[tuple[int, int]] = []
    seen: set[int] = set()
    for qid, inlinks_last_evaluated in rows:
        qid_text = cache._normalize_qid(qid)
        if qid_text is None:
            continue
        qid_num = cache._parse_qid(qid_text)
        if qid_num in seen:
            continue
        seen.add(qid_num)
        normalized.append((qid_num, int(inlinks_last_evaluated)))

    if not normalized:
        return []

    if not create_missing:
        existing = await cache.get_many([f"Q{qid_num}" for qid_num, _observed_at in normalized])
        normalized = [
            (qid_num, observed_at)
            for qid_num, observed_at in normalized
            if f"Q{qid_num}" in existing
        ]
        if not normalized:
            return []

    changed_rows: list[tuple[str, int]] = []
    async with cache._connect() as db:
        for chunk in cache._chunked(normalized):
            values_sql = ", ".join(
                "(%s, %s, %s, %s)" for _ in chunk
            ) if cache._backend_name == "mariadb" else ", ".join(
                "(?, ?, ?, ?)" for _ in chunk
            )
            params: list[object] = []
            for qid_num, observed_at in chunk:
                observed_at_dt = datetime.fromtimestamp(int(observed_at), tz=UTC)
                params.extend(
                    [qid_num, None, int(NotabilityLevel.STRONG), observed_at_dt])
            if cache._backend_name == "mariadb":
                cursor = await db.execute(
                    f"""
                    INSERT INTO inlinks_cache (
                        qid, inlinks_count, n3_inlinks, inlinks_last_evaluated
                    )
                    VALUES {values_sql}
                    ON DUPLICATE KEY UPDATE
                        n3_inlinks = VALUES(n3_inlinks),
                        inlinks_last_evaluated = VALUES(inlinks_last_evaluated)
                    RETURNING qid, n3_inlinks
                    """,
                    params,
                )
                rows = await cursor.fetchall()
                changed_rows.extend(
                    (f"Q{int(row[0])}", int(row[1])) for row in rows)
            else:
                cursor = await db.execute(
                    f"""
                    INSERT INTO inlinks_cache (
                        qid, inlinks_count, n3_inlinks, inlinks_last_evaluated
                    )
                    VALUES {values_sql}
                    ON CONFLICT(qid) DO UPDATE SET
                        n3_inlinks = excluded.n3_inlinks,
                        inlinks_last_evaluated = excluded.inlinks_last_evaluated
                    RETURNING qid, n3_inlinks
                    """,
                    params,
                )
                rows = await cursor.fetchall()
                changed_rows.extend(
                    (f"Q{int(row[0])}", int(row[1])) for row in rows)
    await cache.publish_cache_changes(
        "inlinks", [qid for qid, _level in changed_rows]
    )
    return changed_rows
