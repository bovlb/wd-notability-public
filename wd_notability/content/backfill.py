"""Bounded, oldest-first creation scans for idle workers."""

from __future__ import annotations

import json
import time
from collections.abc import Collection
from datetime import UTC, datetime, timedelta

from wd_notability import cache_state
from wd_notability.models import NotabilityLevel, QID, deduce_n2


def _unknown_n12(n1: int | None, n2a: int | None, n2b: int | None) -> bool:
    def level(value: int | None) -> NotabilityLevel:
        return NotabilityLevel.UNKNOWN if value is None else NotabilityLevel(value)

    return max(level(n1), deduce_n2(level(n2a), level(n2b))) == NotabilityLevel.UNKNOWN


class CreationBackfill:
    state_key: str
    columns: str
    extra_join = ""

    def eligible(self, *values) -> bool:
        raise NotImplementedError

    def __init__(self, cache):
        self.cache = cache
        self.position: tuple[datetime, int] | None = None
        self.loaded = False
        self.dirty = False
        self.next_scan = 0.0
        self.scan_size = 0
        self.caught_up_at: float | None = None

    async def _checkpoint(self) -> None:
        key = self.state_key
        if not self.loaded:
            saved = await cache_state.get_lookup_state(self.cache, key)
            if saved:
                created, qid, self.caught_up_at = json.loads(saved)
                self.position = datetime.fromisoformat(created), int(qid)
            self.loaded = True
        elif self.dirty:
            value = ""
            if self.position:
                created, qid = self.position
                value = json.dumps([created.isoformat(), qid, self.caught_up_at])
            await cache_state.set_lookup_state(self.cache, key, value)
            self.dirty = False

    async def select(self, limit: int, exclude: Collection[QID]) -> list[QID]:
        """Call only after the preceding background batches finish.

        Checkpoint on the next scan so a restart replays unfinished work.
        Bound rows examined even when almost every creation is already known.
        """
        if limit < 1 or time.monotonic() < self.next_scan:
            return []
        await self._checkpoint()
        cutoff = datetime.now(UTC).replace(tzinfo=None) - timedelta(hours=1)
        params: list[object] = [cutoff]
        resume = ""
        if self.position:
            created, qid = self.position
            resume = "AND (cm.creation_time > ? OR (cm.creation_time = ? AND cm.qid > ?))"
            params.extend([created, created, qid])

        window = max(limit, self.scan_size)
        async with self.cache._connect() as db:
            cursor = await db.execute(
                f"""
                SELECT cm.creation_time, cm.qid, ce.deleted, ce.redirect_target,
                       {self.columns}
                FROM creation_metadata cm
                LEFT JOIN content_evaluation ce ON ce.qid = cm.qid
                {self.extra_join}
                WHERE cm.creation_time <= ? {resume}
                ORDER BY cm.creation_time, cm.qid
                LIMIT ?
                """,
                [*params, window],
            )
            rows = await cursor.fetchall()

        selected = []
        for created, number, deleted, redirect, *values in rows:
            self.position = created, int(number)
            self.dirty = True
            qid = f"Q{number}"
            if deleted or redirect is not None or qid in exclude:
                continue
            if self.eligible(*values):
                selected.append(qid)
                if len(selected) == limit:
                    break

        self.scan_size = limit if len(selected) == limit else min(window * 2, 1000)
        if not rows:
            # Follow the moving cutoff without repeatedly scanning the whole
            # history. Periodically revisit failures and late metadata.
            now = time.time()
            if self.caught_up_at is None and self.position:
                self.caught_up_at = now
                self.dirty = True
            elif self.caught_up_at is not None and now - self.caught_up_at >= 86400:
                self.position = None
                self.dirty = True
                self.caught_up_at = None
            await self._checkpoint()
            self.next_scan = time.monotonic() + 30
        return selected


class ContentBackfill(CreationBackfill):
    state_key = cache_state.CONTENT_BACKFILL_KEY
    columns = "ce.n1, ce.n2a, ce.n2b"
    eligible = staticmethod(_unknown_n12)


class InlinksBackfill(CreationBackfill):
    state_key = cache_state.INLINKS_BACKFILL_KEY
    columns = "ce.content_last_revid, ic.n3_inlinks"
    extra_join = "LEFT JOIN inlinks_cache ic ON ic.qid = cm.qid"

    def eligible(self, revision, level) -> bool:
        return revision is not None and level in (None, NotabilityLevel.UNKNOWN)
