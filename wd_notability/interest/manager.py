from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

from wd_notability.item_trace import ItemTraceRecord
from wd_notability.interest.session import InterestSession, _InterestMessage, _normalize_qids
from wd_notability.redis_events import CacheChangeEvent, RedisEventBus

logger = logging.getLogger(__name__)

_FLUSH_TIMEOUT_SECONDS = 1.0
_DB_FLUSH_ATTEMPTS = 3
_DB_FLUSH_RETRY_DELAYS_SECONDS = (0.1, 0.5)
_DB_FLUSH_MAX_COOLDOWN_SECONDS = 30.0
_EVENT_LOAD_BATCH_SIZE = 500


class InterestManager:
    """
    IMPORTANT: This class should be treated as singleton within a given process. 
    """

    def __init__(
        self,
        pubsub: Any,
        *,
        worker_id: str,
        priority: int,
        wants_content: bool = False,
        wants_inlinks: bool = False,
        event_bus: RedisEventBus | None = None,
        change_loader: Callable[[list[str]], Awaitable[dict[str, Any]]] | None = None,
    ) -> None:
        self.pubsub = pubsub
        self.worker_id = worker_id.strip()
        if not self.worker_id:
            raise ValueError("worker_id must not be empty")
        self.priority = int(priority)
        self.wants_content = bool(wants_content)
        self.wants_inlinks = bool(wants_inlinks)
        self.event_bus = event_bus
        self.change_loader = change_loader
        assert self.wants_content or self.wants_inlinks, "At least one of wants_content or wants_inlinks must be True"
        self.current: set[int] = set()
        self._interest_refcounts: dict[int, int] = {}
        self.persisted: set[int] = set()
        self._queue: asyncio.Queue[_InterestMessage | None] = asyncio.Queue()
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._event_task: asyncio.Task | None = None
        self._event_queue: asyncio.Queue[CacheChangeEvent | None] = asyncio.Queue()
        self._session_notifications: asyncio.Queue[InterestSession] = asyncio.Queue()
        self._sessions_by_qid: dict[int, set[InterestSession]] = {}
        self._owner_id = self.worker_id.split(":", 1)[0]
        self._flush_failures = 0

    @classmethod
    async def create(
        cls,
        pubsub: Any,
        *,
        worker_id: str,
        priority: int,
        wants_content: bool = False,
        wants_inlinks: bool = False,
        event_bus: RedisEventBus | None = None,
        change_loader: Callable[[list[str]], Awaitable[dict[str, Any]]] | None = None,
    ) -> "InterestManager":
        manager = cls(
            pubsub,
            worker_id=worker_id,
            priority=priority,
            wants_content=wants_content,
            wants_inlinks=wants_inlinks,
            event_bus=event_bus,
            change_loader=change_loader,
        )
        await manager.start()
        return manager

    def create_session(self, *, notification_key: str | None = None) -> InterestSession:
        return InterestSession(self, notification_key=notification_key)

    def _session_notified(self, session: InterestSession) -> None:
        self._session_notifications.put_nowait(session)

    async def wait_for_session_updates(
        self,
        timeout: float | None = None,
    ) -> tuple[InterestSession, dict[str, Any]] | None:
        try:
            if timeout is None:
                session = await self._session_notifications.get()
            else:
                session = await asyncio.wait_for(
                    self._session_notifications.get(), timeout=timeout
                )
        except TimeoutError:
            return None
        updates = session._take_updates()
        if not updates:
            return None
        return session, updates

    @property
    def events_enabled(self) -> bool:
        return self.event_bus is not None and self.change_loader is not None

    async def start(self) -> None:
        await self._purge_startup_interest()
        if self._task is None:
            self._task = asyncio.create_task(
                self._run(), name=f"interest:{self.worker_id}")

        if self.events_enabled and self._event_task is None:
            self._event_task = asyncio.create_task(
                self._run_events(), name=f"interest-events:{self.worker_id}"
            )

    async def enqueue(
        self,
        *,
        session: InterestSession,
        additions: tuple[int, ...],
        deletions: tuple[int, ...],
    ) -> None:
        if self._stop.is_set():
            logger.warning(
                "InterestManager enqueue called after stop for %s", self.worker_id
            )
            return
        logger.debug(
            "InterestManager enqueue: %d additions, %d deletions for %s",
            len(additions), len(deletions), self.worker_id
        )
        await self._queue.put(
            _InterestMessage(
                session=session,
                additions=additions,
                deletions=deletions,
            )
        )

    async def close(self) -> None:
        self._stop.set()
        await self._queue.put(None)
        await self._event_queue.put(None)
        if self._event_task is not None:
            self._event_task.cancel()
            try:
                await self._event_task
            except asyncio.CancelledError:
                pass
            finally:
                self._event_task = None
        if self._task is not None:
            try:
                await self._task
            finally:
                self._task = None
        deleted = await self._delete_all_interest()
        if deleted and self.persisted:
            await self._record_interest_removed(tuple(sorted(self.persisted)))

    async def _purge_startup_interest(self) -> None:
        delete_owner = getattr(self.pubsub, "delete_interest_for_owner", None)
        if callable(delete_owner):
            await delete_owner(owner_id=self._owner_id)
            return
        delete_worker = getattr(
            self.pubsub, "delete_pubsub_interest_for_worker", None)
        if callable(delete_worker):
            await delete_worker(worker_id=self.worker_id)

    async def _delete_all_interest(self) -> int:
        delete_worker = getattr(
            self.pubsub, "delete_pubsub_interest_for_worker", None)
        if callable(delete_worker):
            try:
                return int(await delete_worker(worker_id=self.worker_id))
            except Exception:
                logger.exception(
                    "InterestManager delete failed for %s", self.worker_id)
        return 0

    async def _record_interest_added(self, qids: tuple[int, ...]) -> None:
        if not qids:
            return

        trace = getattr(getattr(self.pubsub, "cache", None),
                        "item_trace", None)
        if trace is None:
            return

        details = {
            "worker_id": self.worker_id,
            "priority": self.priority,
            "wants_content": self.wants_content,
            "wants_inlinks": self.wants_inlinks,
        }
        emit_many = getattr(trace, "record_interest_added_many", None)
        if not callable(emit_many):
            emit_many = getattr(trace, "record_interest_started_many", None)
        if callable(emit_many):
            await emit_many(
                worker_name=self.worker_id.split(":", 1)[0],
                qids=qids,
                interest_type=self.worker_id,
                details=details,
            )
            return

        emit_one = getattr(trace, "record_event", None)
        if not callable(emit_one):
            return

        for qid in qids:
            await emit_one(
                ItemTraceRecord(
                    qid=qid,
                    event_type="interest_added",
                    worker_name=self.worker_id.split(":", 1)[0],
                    details=details,
                )
            )

    async def _record_interest_removed(self, qids: tuple[int, ...]) -> None:
        if not qids:
            return

        trace = getattr(getattr(self.pubsub, "cache", None),
                        "item_trace", None)
        if trace is None:
            return

        details = {
            "worker_id": self.worker_id,
            "priority": self.priority,
            "wants_content": self.wants_content,
            "wants_inlinks": self.wants_inlinks,
        }
        emit_many = getattr(trace, "record_interest_removed_many", None)
        if not callable(emit_many):
            emit_many = getattr(trace, "record_interest_expired_many", None)
        if callable(emit_many):
            await emit_many(
                worker_name=self.worker_id.split(":", 1)[0],
                qids=qids,
                interest_type=self.worker_id,
                details=details,
            )
            return

        emit_one = getattr(trace, "record_event", None)
        if not callable(emit_one):
            return

        for qid in qids:
            await emit_one(
                ItemTraceRecord(
                    qid=qid,
                    event_type="interest_removed",
                    worker_name=self.worker_id.split(":", 1)[0],
                    details=details,
                )
            )

    async def _record_interest_started(self, qids: tuple[int, ...]) -> None:
        await self._record_interest_added(qids)

    async def _record_interest_expired(self, qids: tuple[int, ...]) -> None:
        await self._record_interest_removed(qids)

    async def _sleep_or_stop(self, delay: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=delay)
        except TimeoutError:
            pass

    async def _flush(self) -> bool:
        adds = self.current - self.persisted
        deletes = self.persisted - self.current
        if not adds and not deletes:
            return True
        for attempt in range(1, _DB_FLUSH_ATTEMPTS + 1):
            try:
                if adds:
                    await self.pubsub.upsert_interest_rows(
                        worker_id=self.worker_id,
                        qids=sorted(adds),
                        priority=self.priority,
                        wants_content=self.wants_content,
                        wants_inlinks=self.wants_inlinks,
                    )
                if deletes:
                    await self.pubsub.delete_interest_rows(
                        worker_id=self.worker_id,
                        qids=sorted(deletes),
                    )
            except Exception:
                if attempt < _DB_FLUSH_ATTEMPTS:
                    delay = _DB_FLUSH_RETRY_DELAYS_SECONDS[attempt - 1]
                    logger.warning(
                        "Interest DB flush retrying for %s: attempt=%s/%s delay=%.1f",
                        self.worker_id,
                        attempt,
                        _DB_FLUSH_ATTEMPTS,
                        delay,
                        exc_info=True,
                    )
                    await self._sleep_or_stop(delay)
                    continue
                self._flush_failures += 1
                logger.error(
                    "Interest DB flush dropped for %s: additions=%s deletions=%s attempts=%s",
                    self.worker_id,
                    len(adds),
                    len(deletes),
                    attempt,
                    exc_info=True,
                )
                return False
            break

        try:
            await self._record_interest_added(tuple(sorted(adds)))
            await self._record_interest_removed(tuple(sorted(deletes)))
        except Exception:
            logger.exception(
                "Interest trace emit failed after flushing %s", self.worker_id)
        self.persisted = set(self.current)
        self._flush_failures = 0
        return True

    def _apply_message(self, message: _InterestMessage) -> None:
        old_size = len(self.current)
        for qid in message.additions:
            self._sessions_by_qid.setdefault(qid, set()).add(message.session)
            self._interest_refcounts[qid] = self._interest_refcounts.get(qid, 0) + 1
            self.current.add(qid)
        for qid in message.deletions:
            sessions = self._sessions_by_qid.get(qid)
            if sessions is not None:
                sessions.discard(message.session)
                if not sessions:
                    del self._sessions_by_qid[qid]
            count = self._interest_refcounts.get(qid, 0)
            if count == 1:
                del self._interest_refcounts[qid]
                self.current.discard(qid)
            elif count > 1:
                self._interest_refcounts[qid] = count - 1
        logger.debug(
            "InterestManager applied message: %d additions, %d deletions for %s (old size %d, new size %d)",
            len(message.additions), len(
                message.deletions), self.worker_id, old_size, len(self.current)
        )

    async def _enqueue_event(self, event: CacheChangeEvent) -> None:
        await self._event_queue.put(event)

    def _accepts_event(self, kind: str) -> bool:
        return (
            (kind == "content" and self.wants_content)
            or (kind == "inlinks" and self.wants_inlinks)
            or (
                kind == "external"
                and self.wants_content
                and self.wants_inlinks
            )
            or kind == "all"
        )

    async def _dispatch_events(self, first: CacheChangeEvent) -> None:
        accepted_first = self._accepts_event(first.kind)
        pending = set(first.qids) if accepted_first else set()
        all_interested = accepted_first and first.all_interested
        while not self._event_queue.empty():
            event = self._event_queue.get_nowait()
            if event is None:
                self._stop.set()
                break
            if self._accepts_event(event.kind):
                pending.update(event.qids)
                all_interested = all_interested or event.all_interested
        if all_interested:
            pending.update(self.current)
        interested = sorted(qid for qid in pending if qid in self._sessions_by_qid)
        if not interested or self.change_loader is None:
            return
        try:
            loaded: dict[str, Any] = {}
            for start in range(0, len(interested), _EVENT_LOAD_BATCH_SIZE):
                chunk = interested[start:start + _EVENT_LOAD_BATCH_SIZE]
                loaded.update(
                    await self.change_loader([f"Q{qid}" for qid in chunk])
                )
        except Exception:
            logger.exception(
                "Interest event load failed for %s QID(s) in %s",
                len(interested),
                self.worker_id,
            )
            return
        updates = {f"Q{qid}": loaded.get(f"Q{qid}") for qid in interested}
        per_session: dict[InterestSession, dict[str, Any]] = {}
        for qid in interested:
            qid_text = f"Q{qid}"
            for session in tuple(self._sessions_by_qid.get(qid, ())):
                per_session.setdefault(session, {})[qid_text] = updates[qid_text]
        for session, session_updates in per_session.items():
            session._notify(session_updates)

    async def _run_events(self) -> None:
        assert self.event_bus is not None
        subscriber = asyncio.create_task(
            self.event_bus.subscribe(self._enqueue_event, self._stop),
            name=f"interest-redis:{self.worker_id}",
        )
        try:
            while not self._stop.is_set():
                event = await self._event_queue.get()
                if event is None:
                    break
                await self._dispatch_events(event)
        finally:
            subscriber.cancel()
            try:
                await asyncio.wait_for(subscriber, timeout=2.0)
            except asyncio.CancelledError:
                pass
            except TimeoutError:
                logger.warning(
                    "Redis subscriber did not stop promptly for %s",
                    self.worker_id,
                )

    async def _run(self) -> None:
        while not self._stop.is_set():
            if self.current != self.persisted:
                flushed = await self._flush()
                if not flushed:
                    delay = min(
                        _DB_FLUSH_MAX_COOLDOWN_SECONDS,
                        float(2 ** min(self._flush_failures - 1, 5)),
                    )
                    await self._sleep_or_stop(delay)
                    continue
            try:
                message = await self._queue.get()
            except asyncio.CancelledError:
                logger.exception(
                    "InterestManager run cancelled for %s", self.worker_id)
                break
            if message is None:
                logger.error(
                    "InterestManager run received empty message for %s", self.worker_id)
                break
            self._apply_message(message)
            pending_since = time.monotonic()

            while not self._stop.is_set():
                if self._queue.empty():
                    break
                timeout = max(0.0, _FLUSH_TIMEOUT_SECONDS -
                              (time.monotonic() - pending_since))
                if timeout <= 0:
                    break
                try:
                    message = await asyncio.wait_for(self._queue.get(), timeout=timeout)
                except TimeoutError:
                    break
                if message is None:
                    self._stop.set()
                    break
                self._apply_message(message)
            flushed = await self._flush()
            if not flushed:
                delay = min(
                    _DB_FLUSH_MAX_COOLDOWN_SECONDS,
                    float(2 ** min(self._flush_failures - 1, 5)),
                )
                await self._sleep_or_stop(delay)

        await self._flush()
