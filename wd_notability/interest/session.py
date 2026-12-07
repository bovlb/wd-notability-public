from __future__ import annotations

from dataclasses import dataclass
import asyncio
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from wd_notability.interest.manager import InterestManager


def _normalize_qids(qids: list[str | int]) -> list[int]:
    seen: set[int] = set()
    normalized: list[int] = []
    for qid in qids:
        if isinstance(qid, int):
            qid_num = qid
        elif isinstance(qid, str) and qid.startswith("Q") and qid[1:].isdigit():
            qid_num = int(qid[1:])
        else:
            raise ValueError("qid must look like Q42 or be an integer")
        if qid_num < 0:
            raise ValueError("qid must be non-negative")
        if qid_num in seen:
            continue
        seen.add(qid_num)
        normalized.append(qid_num)
    return normalized


@dataclass(slots=True)
class _InterestMessage:
    session: "InterestSession"
    additions: tuple[int, ...]
    deletions: tuple[int, ...]


class InterestSession:
    def __init__(
        self,
        manager: "InterestManager",
        *,
        notification_key: str | None = None,
    ) -> None:
        self._manager = manager
        self.notification_key = notification_key
        self._qids: set[int] = set()
        self._closed = False
        self._updates: dict[str, Any] = {}
        self._updates_ready = asyncio.Event()

    @property
    def events_enabled(self) -> bool:
        return self._manager.events_enabled

    def _notify(self, updates: dict[str, Any]) -> None:
        if self._closed or not updates:
            return
        was_empty = not self._updates
        self._updates.update(updates)
        self._updates_ready.set()
        if was_empty and self.notification_key is not None:
            self._manager._session_notified(self)

    def _take_updates(self) -> dict[str, Any]:
        updates = self._updates
        self._updates = {}
        self._updates_ready.clear()
        return updates

    async def wait_for_updates(self, timeout: float | None = None) -> dict[str, Any] | None:
        if self._closed:
            return None
        try:
            if timeout is None:
                await self._updates_ready.wait()
            else:
                await asyncio.wait_for(self._updates_ready.wait(), timeout=timeout)
        except TimeoutError:
            return None
        return self._take_updates()

    async def replace(self, qids: list[str | int]) -> None:
        if self._closed:
            raise RuntimeError("interest session is closed")
        replacement = set(_normalize_qids(qids))
        additions = tuple(sorted(replacement - self._qids))
        deletions = tuple(sorted(self._qids - replacement))
        self._qids = replacement
        await self._manager.enqueue(
            session=self,
            additions=additions,
            deletions=deletions,
        )

    async def clear(self) -> None:
        if self._closed:
            return
        if self._qids:
            deletions = tuple(sorted(self._qids))
            self._qids.clear()
            await self._manager.enqueue(
                session=self,
                additions=(),
                deletions=deletions,
            )

    async def close(self) -> None:
        await self.clear()
        self._closed = True
