"""Refresh one creation month at a time without publishing interest."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime

from wd_notability import cache_state, creation_cache

logger = logging.getLogger(__name__)
KEY = cache_state.CREATION_HISTORY_KEY


def next_month(start: datetime) -> datetime:
    if start.month == 12:
        return start.replace(year=start.year + 1, month=1)
    return start.replace(month=start.month + 1)


async def read_history(cache) -> dict:
    """Overlay independently completed months on the original full scan."""
    await cache.initialize()
    async with cache._connect() as db:
        cursor = await db.execute(
            "SELECT `key`, value FROM lookup_state WHERE `key` = ? OR `key` BETWEEN ? AND ?",
            (KEY, KEY + ":0000-01", KEY + ":9999-12"),
        )
        saved = {key: json.loads(value) for key, value in await cursor.fetchall()}

    initial = saved.pop(KEY, {})
    months = initial.get("months", {})
    refreshed = {month: initial["finished"] for month in months}
    undated = initial.get("undated", 0)
    latest = initial.get("finished", "")
    first = min(months, default=None)
    for key, row in saved.items():
        month = key.split(":")[1]
        if row["finished"] > refreshed.get(month, ""):
            months[month] = row["counts"]
            refreshed[month] = row["finished"]
        if row["finished"] > latest:
            latest = row["finished"]
            undated = row["undated"]
        first = min(first or row["first"], row["first"])
    return {
        "months": months, "refreshed": refreshed, "first": first, "undated": undated,
        "started": min(refreshed.values(), default=latest), "finished": latest,
    }


def select_month(first: datetime, now: datetime, refreshed: dict[str, str]) -> datetime:
    month = datetime(first.year, first.month, 1)
    candidates = []
    while month <= now:
        candidates.append(month)
        month = next_month(month)
    return min(candidates, key=lambda date: (refreshed.get(date.strftime("%Y-%m"), ""), date))


async def refresh_month(cache, *, attempts: dict[str, str] | None = None) -> None:
    history = await read_history(cache)
    async with cache._connect() as db:
        cursor = await db.execute(
            """SELECT MIN(creation_time),
                      (SELECT COUNT(*) FROM creation_metadata WHERE creation_time IS NULL)
               FROM creation_metadata""", (),
        )
        first, undated = (await cursor.fetchall())[0]
    if isinstance(first, str):
        first = datetime.fromisoformat(first)
    now = datetime.now(UTC).replace(tzinfo=None)
    if first is None or first > now:
        return
    refreshed = history["refreshed"]
    if attempts is not None:
        # A repeatedly failing month must not stall the rest of the cycle.
        # Keep attempt times in memory only, never as successful refreshes.
        for key, stamp in attempts.items():
            refreshed[key] = max(stamp, refreshed.get(key, ""))
    start = select_month(first, now, refreshed)
    month = start.strftime("%Y-%m")
    if attempts is not None:
        attempts[month] = datetime.now(UTC).isoformat()
    print(f"Refreshing creation history for {month}", flush=True)
    counts = await creation_cache.creation_month_counts(cache, start, next_month(start))
    row = {
        "first": first.strftime("%Y-%m"), "counts": counts, "undated": undated,
        "finished": datetime.now(UTC).isoformat(),
    }
    await cache_state.set_lookup_state(cache, f"{KEY}:{month}", json.dumps(row))
    if attempts is not None:
        attempts.pop(month, None)
    print(f"Updated {month} with {sum(counts.values())} creations", flush=True)


async def run(cache, *, continuous: bool, delay: float) -> None:
    if not continuous:
        await refresh_month(cache)
        return
    if delay <= 0:
        raise ValueError("The refresh interval must be positive")
    attempts: dict[str, str] = {}
    while True:
        try:
            await refresh_month(cache, attempts=attempts)
        except Exception:
            logger.exception("Creation history refresh failed, retaining the previous counts")
        await asyncio.sleep(delay)
