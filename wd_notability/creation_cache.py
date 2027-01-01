from __future__ import annotations

import time
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from wd_notability.content.db_read import content_stale_expr
from wd_notability.creations import CreationMetadata, _to_epoch_seconds
from wd_notability.creations_status import creation_bucket, has_positive_evidence
from wd_notability.models import NotabilityCriterion, NotabilityLevel, deduce_n2, external_usage_level

if TYPE_CHECKING:
    from wd_notability.evaluation_cache import EvaluationCache


def _creation_fields_from_item(cache: "EvaluationCache", item: object) -> tuple[int, int, int] | None:
    qid = getattr(item, "qid", None)
    qid_num = cache._parse_qid(qid)
    creator_actor_id = getattr(item, "creator_actor_id", None)
    creation_time = getattr(item, "creation_time", None)
    if qid_num is None or creator_actor_id is None or creation_time is None:
        return None
    creation_time_num = _to_epoch_seconds(creation_time)
    if creation_time_num is None:
        return None
    try:
        creator_actor_id_num = cache._as_uint32(creator_actor_id, "creator_actor_id")
    except ValueError:
        return None
    return qid_num, creation_time_num, creator_actor_id_num


def _to_utc_datetime(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, int):
        return datetime.fromtimestamp(value, tz=UTC)
    if isinstance(value, float):
        return datetime.fromtimestamp(value, tz=UTC)
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.isdigit():
        try:
            return datetime.fromtimestamp(int(text), tz=UTC)
        except (OverflowError, ValueError):
            return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


async def upsert_creation_metadata_many(cache: "EvaluationCache", items: Sequence[object]) -> int:
    await cache.initialize()

    if not items:
        return 0

    normalized: list[tuple[int, datetime, int]] = []
    seen: set[int] = set()
    for item in items:
        normalized_item = _creation_fields_from_item(cache, item)
        if normalized_item is None:
            continue
        qid_num, creation_time, creator_actor_id = normalized_item
        if qid_num in seen:
            continue
        seen.add(qid_num)
        creation_time_dt = _to_utc_datetime(creation_time)
        if creation_time_dt is None:
            continue
        normalized.append((qid_num, creation_time_dt, creator_actor_id))

    if not normalized:
        return 0

    started = time.perf_counter()
    updated = 0

    if cache._backend_name == "mariadb":
        async with cache._write_guard():
            async with cache._connect() as db:
                for chunk in cache._chunked(normalized):
                    await db.execute("BEGIN IMMEDIATE")
                    values_sql = ", ".join("(%s, %s, %s)" for _ in chunk)
                    params: list[object] = []
                    for qid_num, creation_time, creator_actor_id in chunk:
                        params.extend([qid_num, creation_time, creator_actor_id])
                    cursor = await db.execute(
                        f"""
                        INSERT INTO creation_metadata (
                            qid, creation_time, creator_actor_id
                        )
                        VALUES {values_sql}
                        ON DUPLICATE KEY UPDATE
                            creation_time = CASE
                                WHEN creation_metadata.creation_time IS NULL
                                  OR VALUES(creation_time) < creation_metadata.creation_time
                                THEN VALUES(creation_time)
                                ELSE creation_metadata.creation_time
                            END,
                            creator_actor_id = CASE
                                WHEN creation_metadata.creation_time IS NULL
                                  OR VALUES(creation_time) < creation_metadata.creation_time
                                THEN VALUES(creator_actor_id)
                                WHEN creation_metadata.creator_actor_id IS NULL
                                THEN VALUES(creator_actor_id)
                                ELSE creation_metadata.creator_actor_id
                            END
                        RETURNING qid
                        """,
                        params,
                    )
                    rows = await cursor.fetchall()
                    updated += len(rows)
                    await db.commit()
        cache._warn_slow_write("upsert_creation_metadata_many", started, row_count=len(normalized))
        return updated

    async with cache._write_guard():
        async with cache._connect() as db:
            for chunk in cache._chunked(normalized):
                await db.execute("BEGIN IMMEDIATE")
                values_sql = ", ".join("(?, ?, ?)" for _ in chunk)
                params: list[object] = []
                for qid_num, creation_time, creator_actor_id in chunk:
                    params.extend([qid_num, creation_time, creator_actor_id])
                cursor = await db.execute(
                    f"""
                    INSERT INTO creation_metadata (
                        qid, creation_time, creator_actor_id
                    )
                    VALUES {values_sql}
                    ON CONFLICT(qid) DO UPDATE SET
                        creation_time = CASE
                            WHEN creation_metadata.creation_time IS NULL
                              OR excluded.creation_time < creation_metadata.creation_time
                            THEN excluded.creation_time
                            ELSE creation_metadata.creation_time
                        END,
                        creator_actor_id = CASE
                            WHEN creation_metadata.creation_time IS NULL
                              OR excluded.creation_time < creation_metadata.creation_time
                            THEN excluded.creator_actor_id
                            WHEN creation_metadata.creator_actor_id IS NULL
                            THEN excluded.creator_actor_id
                            ELSE creation_metadata.creator_actor_id
                        END
                    RETURNING qid
                    """,
                    params,
                )
                rows = await cursor.fetchall()
                updated += len(rows)
                await db.commit()

    cache._warn_slow_write("upsert_creation_metadata_many", started, row_count=len(normalized))
    return updated


async def list_missing_creation_qids(cache: "EvaluationCache", limit: int | None = None) -> list[str]:
    await cache.initialize()

    async with cache._connect() as db:
        if limit is None:
            cursor = await db.execute(
                """
                SELECT ce.qid
                FROM content_evaluation ce
                LEFT JOIN creation_metadata cm
                  ON cm.qid = ce.qid
                WHERE cm.qid IS NULL
                   OR cm.creation_time IS NULL
                   OR cm.creator_actor_id IS NULL
                ORDER BY ce.qid DESC
                """
            )
        else:
            cursor = await db.execute(
                """
                SELECT ce.qid
                FROM content_evaluation ce
                LEFT JOIN creation_metadata cm
                  ON cm.qid = ce.qid
                WHERE cm.qid IS NULL
                   OR cm.creation_time IS NULL
                   OR cm.creator_actor_id IS NULL
                ORDER BY ce.qid DESC
                LIMIT ?
                """,
                (limit,),
            )
        rows = await cursor.fetchall()

    return [f"Q{int(row[0])}" for row in rows]


async def count_missing_creation_qids(cache: "EvaluationCache") -> int:
    await cache.initialize()

    async with cache._connect() as db:
        cursor = await db.execute(
            """
            SELECT COUNT(*)
            FROM content_evaluation ce
            LEFT JOIN creation_metadata cm
              ON cm.qid = ce.qid
            WHERE cm.qid IS NULL
               OR cm.creation_time IS NULL
               OR cm.creator_actor_id IS NULL
            """
        )
        row = await cursor.fetchone()

    return int(row[0]) if row and row[0] is not None else 0


def _report_bucket(deleted, redirect, has_revision, sitelinks, claims, n1, n2a, n2b,
                   inlinks, evaluated, sdc, wiki, osm) -> str:
    level = NotabilityLevel.UNKNOWN
    if evaluated or sdc or wiki or osm:
        if has_revision:
            level = max(NotabilityLevel(n1), deduce_n2(NotabilityLevel(n2a), NotabilityLevel(n2b)))
        level = max(level, NotabilityLevel(inlinks) if inlinks is not None else NotabilityLevel.UNKNOWN)
        if sdc:
            level = max(level, external_usage_level(NotabilityCriterion.N3_SDC))
        if wiki:
            level = max(level, external_usage_level(NotabilityCriterion.N3_WIKISUB))
        if osm:
            level = max(level, external_usage_level(NotabilityCriterion.N3_OSM))
    # Only unresolved aggregates can conceal a positive component.
    positive = level == NotabilityLevel.UNKNOWN and (
        sdc or wiki or osm
        or (has_revision and has_positive_evidence(n1, n2a, n2b))
        or (inlinks is not None and has_positive_evidence(inlinks))
    )
    bucket = creation_bucket(
        level, positive=bool(positive), deleted=bool(deleted), redirect=bool(redirect),
        empty=has_revision and not sitelinks and not claims,
    )
    return bucket.replace("_", "-")


async def list_creator_report_rows(
    cache: "EvaluationCache", actor_id: int | Sequence[int], *, after: int, limit: int, before: int | None = None,
    start: datetime | None = None, end: datetime | None = None,
) -> list[tuple[str, str, int | None, bool]]:
    """Read the four report fields directly, without building subscription snapshots."""
    await cache.initialize()
    actors = [actor_id] if isinstance(actor_id, int) else actor_id
    if not actors:
        return []
    placeholders = ", ".join("?" for _ in actors)
    conditions = [f"cm.creator_actor_id IN ({placeholders})", "cm.qid > ?"]
    params: list[object] = [*actors, after]
    # Supplying before selects descending pages. Zero starts at the newest QID.
    order = "DESC" if before is not None else "ASC"
    if before:
        conditions.append("cm.qid < ?")
        params.append(before)
    if start is not None:
        conditions.append("cm.creation_time >= ?")
        params.append(start)
    if end is not None:
        conditions.append("cm.creation_time < ?")
        params.append(end)

    # Check events by item without grouping the entire event table for each report page.
    stale_expr = content_stale_expr(cache, event_expr="""EXISTS (
        SELECT 1 FROM content_deletion_events de WHERE de.qid = cm.qid
        AND (ce.last_updated IS NULL OR de.event_timestamp > ce.last_updated)
    )""")
    # OSM can have several tags per item. Only presence affects the class.
    async with cache._connect() as db:
        cursor = await db.execute(
            f"""
            SELECT cm.qid, cm.creation_time, ce.deleted, ce.redirect_target,
                   ce.content_last_revid, ce.has_sitelinks_count, ce.has_claims_count,
                   ce.n1, ce.n2a, ce.n2b, ic.n3_inlinks,
                   ce.qid IS NOT NULL OR ic.qid IS NOT NULL OR rc.recent_changes_last_revid IS NOT NULL,
                   su.usage_count IS NOT NULL, ws.qid IS NOT NULL,
                   EXISTS (SELECT 1 FROM osm_usage_v2 osm WHERE osm.qid = cm.qid AND osm.count IS NOT NULL),
                   CASE WHEN {stale_expr} THEN 1 ELSE 0 END
            FROM creation_metadata cm
            LEFT JOIN content_evaluation ce ON ce.qid = cm.qid
            LEFT JOIN inlinks_cache ic ON ic.qid = cm.qid
            LEFT JOIN recent_modification rc ON rc.qid = cm.qid
            LEFT JOIN sdc_usage su ON su.qid = cm.qid
            LEFT JOIN wiki_subscribers ws ON ws.qid = cm.qid
            {cache._redirect_target_join_clause()}
            {cache._content_policy_join_clause()}
            WHERE {" AND ".join(conditions)}
            ORDER BY cm.qid {order} LIMIT ?
            """,
            [*params, limit],
        )
        rows = await cursor.fetchall()

    result = []
    for (qid, created, deleted, redirect, revid, sitelinks, claims, n1, n2a, n2b,
         inlinks, evaluated, sdc, wiki, osm, stale) in rows:
        bucket = _report_bucket(deleted, redirect is not None, revid is not None, sitelinks, claims,
                                n1, n2a, n2b, inlinks, evaluated, sdc, wiki, osm)
        result.append((f"Q{qid}", bucket, _to_epoch_seconds(created), bool(stale)))
    return result


async def list_creation_metadata(
    cache: "EvaluationCache",
    *,
    start: str | None = None,
    end: str | None = None,
    creator_actor_ids: Sequence[object] | None = None,
) -> list[CreationMetadata]:
    await cache.initialize()

    start_dt = _to_utc_datetime(start) if start is not None else None
    end_dt = _to_utc_datetime(end) if end is not None else None

    creator_ids: list[int] = []
    seen: set[int] = set()
    for value in creator_actor_ids or []:
        try:
            creator_id = cache._as_uint32(value, "creator_actor_id")
        except ValueError:
            continue
        if creator_id in seen:
            continue
        seen.add(creator_id)
        creator_ids.append(creator_id)

    where_clauses = [
        "cm.creation_time IS NOT NULL",
        "cm.creator_actor_id IS NOT NULL",
    ]
    params: list[object] = []
    if start_dt is not None:
        where_clauses.append("cm.creation_time >= ?")
        params.append(start_dt)
    if end_dt is not None:
        where_clauses.append("cm.creation_time < ?")
        params.append(end_dt)
    if creator_ids:
        placeholders = ", ".join(["?"] * len(creator_ids))
        where_clauses.append(f"cm.creator_actor_id IN ({placeholders})")
        params.extend(creator_ids)

    query = f"""
        SELECT cm.qid, cm.creator_actor_id, cm.creation_time
        FROM creation_metadata cm
        WHERE {' AND '.join(where_clauses)}
        ORDER BY cm.creation_time ASC, cm.qid ASC
    """

    async with cache._connect() as db:
        cursor = await db.execute(query, params)
        rows = await cursor.fetchall()

    result: list[CreationMetadata] = []
    for qid, creator_actor_id, creation_time in rows:
        normalized_qid = f"Q{int(qid)}"
        try:
            creator_actor_id_num = int(creator_actor_id)
        except (TypeError, ValueError):
            continue
        if creation_time is None:
            continue
        creation_time_num = _to_epoch_seconds(creation_time)
        if creation_time_num is None:
            continue
        result.append(
            CreationMetadata(
                qid=normalized_qid,
                creator_actor_id=creator_actor_id_num,
                creation_time=creation_time_num,
            )
        )
    return result


async def get_creation_metadata_many(
    cache: "EvaluationCache",
    qids: Sequence[object],
) -> dict[str, CreationMetadata]:
    await cache.initialize()

    qid_nums: list[int] = []
    qid_lookup: dict[int, str] = {}
    seen: set[int] = set()
    for qid in qids:
        qid_num = cache._parse_qid(qid)
        if qid_num in seen:
            continue
        seen.add(qid_num)
        qid_nums.append(qid_num)
        qid_lookup[qid_num] = cache._normalize_qid(qid)

    if not qid_nums:
        return {}

    result: dict[str, CreationMetadata] = {}
    chunk_size = 500
    async with cache._connect() as db:
        for start in range(0, len(qid_nums), chunk_size):
            chunk = qid_nums[start : start + chunk_size]
            placeholders = ", ".join(["?"] * len(chunk))
            cursor = await db.execute(
                f"""
                SELECT cm.qid, cm.creator_actor_id, cm.creation_time
                FROM creation_metadata cm
                WHERE cm.qid IN ({placeholders})
                  AND cm.creator_actor_id IS NOT NULL
                  AND cm.creation_time IS NOT NULL
                ORDER BY cm.qid ASC
                """,
                chunk,
            )
            rows = await cursor.fetchall()
            for qid, creator_actor_id, creation_time in rows:
                try:
                    creator_actor_id_num = int(creator_actor_id)
                except (TypeError, ValueError):
                    continue
                if creation_time is None:
                    continue
                creation_time_num = _to_epoch_seconds(creation_time)
                if creation_time_num is None:
                    continue
                normalized_qid = qid_lookup.get(int(qid))
                if normalized_qid is None:
                    continue
                result[normalized_qid] = CreationMetadata(
                    qid=normalized_qid,
                    creator_actor_id=creator_actor_id_num,
                    creation_time=creation_time_num,
                )
    return result


async def upsert_recent_changes_last_revids(cache: "EvaluationCache", qids: dict[str | int, int]) -> int:
    await cache.initialize()

    if not qids:
        return 0

    normalized: dict[int, int] = {}
    for qid, revid in qids.items():
        qid_num = cache._parse_qid(qid)
        revid_num = cache._as_uint32(revid, "recent_changes_last_revid")
        previous = normalized.get(qid_num)
        if previous is None or revid_num > previous:
            normalized[qid_num] = revid_num

    if not normalized:
        return 0

    started = time.perf_counter()
    updated = 0

    if cache._backend_name == "mariadb":
        async with cache._write_guard():
            async with cache._connect() as db:
                for chunk in cache._chunked(list(normalized.items())):
                    await db.execute("BEGIN IMMEDIATE")
                    values_sql = ", ".join("(%s, %s)" for _ in chunk)
                    params: list[int] = []
                    for qid_num, revid in chunk:
                        params.extend([qid_num, revid])
                    cursor = await db.execute(
                        f"""
                        INSERT INTO recent_modification (
                            qid, recent_changes_last_revid
                        )
                        VALUES {values_sql}
                        ON DUPLICATE KEY UPDATE
                            recent_changes_last_revid = CASE
                                WHEN recent_modification.recent_changes_last_revid IS NULL
                                  OR recent_modification.recent_changes_last_revid < VALUES(recent_changes_last_revid)
                                THEN VALUES(recent_changes_last_revid)
                                ELSE recent_modification.recent_changes_last_revid
                            END
                        RETURNING qid
                        """,
                        params,
                    )
                    rows = await cursor.fetchall()
                    updated += len(rows)
                    await db.commit()
        cache._warn_slow_write("upsert_recent_changes_last_revids", started, row_count=updated)
        return updated

    async with cache._write_guard():
        async with cache._connect() as db:
            for chunk in cache._chunked(list(normalized.items())):
                await db.execute("BEGIN IMMEDIATE")
                values_sql = ", ".join("(?, ?)" for _ in chunk)
                params: list[int] = []
                for qid_num, revid in chunk:
                    params.extend([qid_num, revid])
                cursor = await db.execute(
                    f"""
                    INSERT INTO recent_modification (
                        qid, recent_changes_last_revid
                    )
                    VALUES {values_sql}
                    ON CONFLICT(qid) DO UPDATE SET
                        recent_changes_last_revid = CASE
                            WHEN recent_modification.recent_changes_last_revid IS NULL
                              OR recent_modification.recent_changes_last_revid < excluded.recent_changes_last_revid
                            THEN excluded.recent_changes_last_revid
                            ELSE recent_modification.recent_changes_last_revid
                        END
                    RETURNING qid
                    """,
                    params,
                )
                rows = await cursor.fetchall()
                updated += len(rows)
                await db.commit()

    cache._warn_slow_write("upsert_recent_changes_last_revids", started, row_count=updated)
    return updated


async def creation_month_counts(
    cache: "EvaluationCache", start: datetime, end: datetime, *, batch_size: int = 10_000,
) -> dict[str, int]:
    """Aggregate a half-open UTC month in bounded creation-time index ranges."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    counts: dict[str, int] = {}
    first_qid = None
    while True:
        rows, boundary = await _creation_count_page(cache, start, end, first_qid, batch_size, by_creator=False)
        for *fields, count in rows:
            bucket = _report_bucket(*fields)
            counts[bucket] = counts.get(bucket, 0) + count
        if not boundary:
            return counts
        start, first_qid = boundary


async def creation_dashboard_page(cache, start, end, first_qid=None, *, batch_size=10_000):
    """Return cached counts for one page, or None for a small live report."""
    page = await _creation_count_page(cache, start, end, first_qid, batch_size, by_creator=True)
    if page is None:
        return None
    rows, boundary = page
    counts = {}
    for *fields, actor, hour, count in rows:
        key = (actor, hour, _report_bucket(*fields))
        counts[key] = counts.get(key, 0) + count
    names = await cache.lookup_actor_names(list({actor for actor, _, _ in counts}))
    summary = [
        {"creator": names.get(actor, "Unknown creator"), "creation_time": hour.replace(" ", "T") + ":00:00Z",
         "overall": bucket, "count": count}
        for (actor, hour, bucket), count in counts.items()
    ]
    next_page = None
    if boundary:
        stamp, qid = boundary
        next_page = {"start": _to_utc_datetime(stamp).isoformat(), "first_qid": qid}
    return {"summary": summary, "next": next_page}


async def _creation_count_page(cache, start, end, first_qid, batch_size, *, by_creator):
    await cache.initialize()
    async with cache._connect() as db:
        # The secondary index includes the QID primary key. Resume inclusively
        # at the first unprocessed row, even when timestamps are identical.
        lower = "cm.creation_time >= ?"
        params = [start]
        if first_qid is not None:
            lower = "(cm.creation_time > ? OR (cm.creation_time = ? AND cm.qid >= ?))"
            params = [start, start, first_qid]
        cursor = await db.execute(
            f"""
            SELECT cm.creation_time, cm.qid FROM creation_metadata cm
            WHERE {lower} AND cm.creation_time < ?
            ORDER BY cm.creation_time, cm.qid
            LIMIT 1 OFFSET ?
            """,
            [*params, end, batch_size],
        )
        boundary = await cursor.fetchall()
        if not boundary and by_creator and first_qid is None:
            # Small dashboards retain their live per-item subscriptions.
            return None
        upper = "cm.creation_time < ?"
        stop = [end]
        if boundary:
            stamp, qid = boundary[0]
            upper = "(cm.creation_time < ? OR (cm.creation_time = ? AND cm.qid < ?))"
            stop = [stamp, stamp, qid]
        # Keep hourly detail so changing the dashboard grouping needs no new scan.
        dimensions = "cm.creator_actor_id, SUBSTR(cm.creation_time, 1, 13)," if by_creator else ""
        group = ",14,15" if by_creator else ""
        creator_filter = "AND cm.creator_actor_id IS NOT NULL" if by_creator else ""
        cursor = await db.execute(
            f"""
            SELECT ce.deleted,
                   ce.redirect_target IS NOT NULL, ce.content_last_revid IS NOT NULL,
                   ce.has_sitelinks_count > 0, ce.has_claims_count > 0,
                   ce.n1, ce.n2a, ce.n2b, ic.n3_inlinks,
                   ce.qid IS NOT NULL OR ic.qid IS NOT NULL OR rm.recent_changes_last_revid IS NOT NULL,
                   su.usage_count IS NOT NULL, ws.qid IS NOT NULL,
                   EXISTS (SELECT 1 FROM osm_usage_v2 osm WHERE osm.qid = cm.qid AND osm.count IS NOT NULL),
                   {dimensions} COUNT(*)
            FROM creation_metadata cm
            LEFT JOIN content_evaluation ce ON ce.qid = cm.qid
            LEFT JOIN inlinks_cache ic ON ic.qid = cm.qid
            LEFT JOIN recent_modification rm ON rm.qid = cm.qid
            LEFT JOIN sdc_usage su ON su.qid = cm.qid
            LEFT JOIN wiki_subscribers ws ON ws.qid = cm.qid
            WHERE {lower} AND {upper} {creator_filter}
            GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13{group}
            """,
            [*params, *stop],
        )
        return await cursor.fetchall(), boundary[0] if boundary else None
