from __future__ import annotations

import time
from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from wd_notability.evaluation_cache import EvaluationCache


def _normalize_actor_name(value: object) -> str | None:
    if isinstance(value, bytes):
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value or None


def _actor_fields_from_item(cache: "EvaluationCache", item: object) -> tuple[int, str] | None:
    if isinstance(item, (tuple, list)) and len(item) >= 2:
        actor_id_value = item[0]
        actor_name_value = item[1]
    else:
        actor_id_value = getattr(item, "actor_id", None)
        actor_name_value = getattr(item, "actor_name", getattr(item, "username", None))

    if actor_id_value is None or actor_name_value is None:
        return None

    try:
        actor_id = cache._as_uint64(actor_id_value, "actor_id")
    except ValueError:
        return None

    actor_name = _normalize_actor_name(actor_name_value)
    if actor_name is None:
        return None
    return actor_id, actor_name


async def upsert_actor_many(cache: "EvaluationCache", items: Sequence[object]) -> int:
    await cache.initialize()

    if not items:
        return 0

    normalized: list[tuple[int, str]] = []
    seen: set[int] = set()
    for item in items:
        normalized_item = _actor_fields_from_item(cache, item)
        if normalized_item is None:
            continue
        actor_id, actor_name = normalized_item
        if actor_id in seen:
            continue
        seen.add(actor_id)
        normalized.append((actor_id, actor_name))

    if not normalized:
        return 0

    started = time.perf_counter()
    updated = 0

    async with cache._write_guard():
        async with cache._connect() as db:
            for chunk in cache._chunked(normalized):
                await db.execute("BEGIN IMMEDIATE")
                values_sql = ", ".join("(%s, %s, CURRENT_TIMESTAMP(6))" for _ in chunk)
                params: list[object] = []
                for actor_id, actor_name in chunk:
                    params.extend([actor_id, actor_name])
                cursor = await db.execute(
                    f"""
                    REPLACE INTO actors (
                        actor_id, actor_name, last_updated
                    )
                    VALUES {values_sql}
                    """,
                    params,
                )
                updated += max(0, int(cursor.rowcount))
                await db.commit()

    cache._warn_slow_write("upsert_actor_many", started, row_count=len(normalized))
    return updated


async def lookup_actor_names(cache: "EvaluationCache", actor_ids: Sequence[object]) -> dict[int, str]:
    await cache.initialize()

    normalized_ids: list[int] = []
    seen: set[int] = set()
    for actor_id in actor_ids:
        try:
            actor_id_num = cache._as_uint64(actor_id, "actor_id")
        except ValueError:
            continue
        if actor_id_num in seen:
            continue
        seen.add(actor_id_num)
        normalized_ids.append(actor_id_num)

    if not normalized_ids:
        return {}

    placeholders = ", ".join("?" for _ in normalized_ids)
    query = f"""
        SELECT actor_id, actor_name
        FROM actors
        WHERE actor_id IN ({placeholders})
    """

    async with cache._connect() as db:
        cursor = await db.execute(query, normalized_ids)
        rows = await cursor.fetchall()

    result: dict[int, str] = {}
    for actor_id, actor_name in rows:
        actor_name_text = _normalize_actor_name(actor_name)
        if actor_name_text is None:
            continue
        try:
            result[int(actor_id)] = actor_name_text
        except (TypeError, ValueError):
            continue
    return result


async def lookup_actor_ids(cache: "EvaluationCache", actor_names: Sequence[object]) -> dict[str, int]:
    await cache.initialize()

    normalized_names: list[str] = []
    seen: set[str] = set()
    for actor_name in actor_names:
        actor_name_text = _normalize_actor_name(actor_name)
        if actor_name_text is None or actor_name_text in seen:
            continue
        seen.add(actor_name_text)
        normalized_names.append(actor_name_text)

    if not normalized_names:
        return {}

    placeholders = ", ".join("?" for _ in normalized_names)
    query = f"""
        SELECT actor_name, actor_id
        FROM actors
        WHERE actor_name IN ({placeholders})
    """

    async with cache._connect() as db:
        cursor = await db.execute(query, normalized_names)
        rows = await cursor.fetchall()

    result: dict[str, int] = {}
    for actor_name, actor_id in rows:
        actor_name_text = _normalize_actor_name(actor_name)
        if actor_name_text is None:
            continue
        try:
            result[actor_name_text] = int(actor_id)
        except (TypeError, ValueError):
            continue
    return result


async def scan_missing_actor_ids(
    cache: "EvaluationCache", *, after_actor_id: int, limit: int
) -> tuple[list[int], int]:
    await cache.initialize()

    # Limit the distinct IDs before joining so the actor index can supply a bounded page.
    async with cache._connect() as db:
        cursor = await db.execute(
            """
            SELECT page.creator_actor_id, a.actor_id IS NULL
            FROM (
                SELECT DISTINCT creator_actor_id
                FROM creation_metadata
                WHERE creator_actor_id > ?
                ORDER BY creator_actor_id ASC
                LIMIT ?
            ) AS page
            LEFT JOIN actors a ON a.actor_id = page.creator_actor_id
            ORDER BY page.creator_actor_id ASC
            """,
            (after_actor_id, limit),
        )
        rows = await cursor.fetchall()

    missing = [int(actor_id) for actor_id, is_missing in rows if is_missing]
    next_after_actor_id = int(rows[-1][0]) if len(rows) == limit else 0
    return missing, next_after_actor_id


async def count_missing_actor_ids(cache: "EvaluationCache") -> int:
    await cache.initialize()

    async with cache._connect() as db:
        cursor = await db.execute(
            """
            SELECT COUNT(DISTINCT cm.creator_actor_id)
            FROM creation_metadata cm
            LEFT JOIN actors a
              ON a.actor_id = cm.creator_actor_id
            WHERE cm.creator_actor_id IS NOT NULL
              AND a.actor_id IS NULL
            """
        )
        row = await cursor.fetchone()

    return int(row[0]) if row and row[0] is not None else 0
