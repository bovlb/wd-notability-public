from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

import redis.asyncio as redis

logger = logging.getLogger(__name__)

_EVENT_VERSION = 1
_DEFAULT_HOST = "redis.svc.tools.eqiad1.wikimedia.cloud"
_DEFAULT_PORT = 6379
_DEFAULT_DB = 0
_DEFAULT_TIMEOUT_SECONDS = 1.0
_DEFAULT_RECONNECT_SECONDS = 1.0
_PUBLISH_BATCH_SIZE = 1000


@dataclass(frozen=True, slots=True)
class CacheChangeEvent:
    kind: str
    qids: tuple[int, ...]
    all_interested: bool = False


class RedisEventBus:
    """Best-effort cache-change notifications over prefixed Redis Pub/Sub."""

    def __init__(
        self,
        *,
        host: str,
        port: int,
        database: int,
        prefix: str,
        timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS,
    ) -> None:
        namespace = prefix.strip()
        if not namespace:
            raise ValueError("Redis prefix must not be empty")
        self.channel = f"{namespace}cache-changes"
        self.timeout_seconds = max(0.1, float(timeout_seconds))
        self._client = redis.Redis(
            host=host,
            port=int(port),
            db=int(database),
            decode_responses=True,
            socket_connect_timeout=self.timeout_seconds,
            socket_timeout=self.timeout_seconds,
            health_check_interval=30,
        )
        self._closed = False

    @classmethod
    def from_env(cls) -> "RedisEventBus | None":
        prefix = os.getenv("WD_NOTABILITY_REDIS_PREFIX", "").strip()
        if not prefix:
            return None
        return cls(
            host=os.getenv("REDIS_HOST", _DEFAULT_HOST).strip() or _DEFAULT_HOST,
            port=int(os.getenv("REDIS_PORT", str(_DEFAULT_PORT))),
            database=int(os.getenv("REDIS_DB", str(_DEFAULT_DB))),
            prefix=prefix,
            timeout_seconds=float(
                os.getenv(
                    "WD_NOTABILITY_REDIS_TIMEOUT_SECONDS",
                    str(_DEFAULT_TIMEOUT_SECONDS),
                )
            ),
        )

    @staticmethod
    def _normalize_qids(qids: Sequence[str | int]) -> tuple[int, ...]:
        normalized: set[int] = set()
        for qid in qids:
            try:
                if isinstance(qid, str):
                    text = qid.strip()
                    if text.startswith("Q") and text[1:].isdigit():
                        qid_num = int(text[1:])
                    elif text.isdigit():
                        qid_num = int(text)
                    else:
                        continue
                else:
                    qid_num = int(qid)
            except (TypeError, ValueError):
                continue
            if qid_num >= 0:
                normalized.add(qid_num)
        return tuple(sorted(normalized))

    async def publish(
        self,
        kind: str,
        qids: Sequence[str | int],
        *,
        all_interested: bool = False,
    ) -> None:
        if self._closed:
            return
        event_kind = kind.strip()
        if not event_kind:
            raise ValueError("Redis event kind must not be empty")
        normalized = self._normalize_qids(qids)
        if all_interested:
            payload = json.dumps(
                {
                    "v": _EVENT_VERSION,
                    "kind": event_kind,
                    "qids": [],
                    "all": True,
                },
                separators=(",", ":"),
            )
            async with asyncio.timeout(self.timeout_seconds):
                await self._client.publish(self.channel, payload)
            return
        for start in range(0, len(normalized), _PUBLISH_BATCH_SIZE):
            payload = json.dumps(
                {
                    "v": _EVENT_VERSION,
                    "kind": event_kind,
                    "qids": normalized[start:start + _PUBLISH_BATCH_SIZE],
                },
                separators=(",", ":"),
            )
            async with asyncio.timeout(self.timeout_seconds):
                await self._client.publish(self.channel, payload)

    @staticmethod
    def _decode_event(raw: object) -> CacheChangeEvent | None:
        if not isinstance(raw, str):
            return None
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return None
        if not isinstance(payload, dict) or payload.get("v") != _EVENT_VERSION:
            return None
        kind = payload.get("kind")
        qids = payload.get("qids")
        all_interested = payload.get("all") is True
        if not isinstance(kind, str) or not isinstance(qids, list):
            return None
        normalized = RedisEventBus._normalize_qids(qids)
        if not normalized and not all_interested:
            return None
        return CacheChangeEvent(
            kind=kind,
            qids=normalized,
            all_interested=all_interested,
        )

    async def subscribe(
        self,
        handler: Callable[[CacheChangeEvent], Awaitable[None]],
        stop: asyncio.Event,
    ) -> None:
        while not stop.is_set() and not self._closed:
            pubsub = self._client.pubsub()
            try:
                async with asyncio.timeout(self.timeout_seconds):
                    await pubsub.subscribe(self.channel)
                while not stop.is_set() and not self._closed:
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=1.0,
                    )
                    if message is None or message.get("type") != "message":
                        continue
                    event = self._decode_event(message.get("data"))
                    if event is not None:
                        await handler(event)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "Redis event subscription disconnected; retrying",
                    exc_info=True,
                )
                try:
                    await asyncio.wait_for(
                        stop.wait(), timeout=_DEFAULT_RECONNECT_SECONDS
                    )
                except TimeoutError:
                    pass
            finally:
                try:
                    async with asyncio.timeout(self.timeout_seconds):
                        await pubsub.aclose()
                except Exception:
                    logger.warning(
                        "Redis Pub/Sub close did not complete cleanly",
                        exc_info=True,
                    )

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            async with asyncio.timeout(self.timeout_seconds):
                await self._client.aclose()
        except Exception:
            logger.warning(
                "Redis client close did not complete cleanly",
                exc_info=True,
            )


async def publish_event_from_env(
    kind: str,
    qids: Sequence[str | int] = (),
    *,
    all_interested: bool = False,
) -> None:
    """Publish from a standalone builder without sharing application state."""
    bus = RedisEventBus.from_env()
    if bus is None:
        return
    try:
        await bus.publish(kind, qids, all_interested=all_interested)
    except Exception:
        logger.warning(
            "Redis cache-change publish failed: kind=%s qids=%s all=%s",
            kind,
            len(qids),
            all_interested,
            exc_info=True,
        )
    finally:
        await bus.close()
