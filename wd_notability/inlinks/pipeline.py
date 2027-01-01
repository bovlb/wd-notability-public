from __future__ import annotations

import asyncio
import logging
import random
from dataclasses import dataclass
from time import monotonic, time
from types import SimpleNamespace
from typing import Any, Awaitable, Callable, Sequence, TypeVar

import pymysql

from wd_notability.content.backfill import InlinksBackfill
from wd_notability.evaluation_cache import EvaluationCache
from wd_notability.inlinks.constants import INLINKS_STRONG_COUNT_THRESHOLD
from wd_notability.inlinks.blackboard import InlinksBlackboard
from wd_notability.inlinks import db_read as inlinks_db_read
from wd_notability.inlinks.direct import content_dependencies, direct_source_kind
from wd_notability.inlinks.source import INLINKS_SOURCE, InlinksReplicaTimeoutError
from wd_notability.item_trace import ItemTraceRecord
from wd_notability.models import NotabilityLevel, deduce_n2
from wd_notability.redis_events import RedisEventBus
from wd_notability.sql_audit import sql_audit_scope

logger = logging.getLogger(__name__)

# Poll interval for refreshing inlinks interest from the cache.
INLINKS_POLL_SECONDS = 1.0
# Minimum age before a cached inlinks count is treated as stale.
INLINKS_COUNTS_REFRESH_SECONDS = 10.0
# Minimum age before a cached inlinks graph is treated as stale.
INLINKS_GRAPH_REFRESH_SECONDS = 10.0
# Minimum age before an inlinks evaluation is revisited.
INLINKS_EVALUATION_REFRESH_SECONDS = 1.0
# Batch size for fetching inlinks counts.
INLINKS_COUNT_BATCH_SIZE = 1000
# Maximum total slow-horse strike weight to keep in a single count batch.
INLINKS_COUNT_SLOW_HORSE_BUDGET = 25
# Wait time before re-checking inlinks counts.
INLINKS_COUNTS_WAIT_SECONDS = 1.0
# Wait time before re-checking inlinks graph.
INLINKS_GRAPH_WAIT_SECONDS = 1.0
# Grace period for inlinks interest before it is considered stale.
INLINKS_INTEREST_GRACE_SECONDS = 1.0
# Wait time before re-checking inlinks evaluations.
INLINKS_EVALUATION_WAIT_SECONDS = 1.0
# Slow repair pass for Pub/Sub notifications missed during disconnects.
INLINKS_EVALUATION_RECONCILE_SECONDS = 60.0
# Maximum items the interest publisher emits per poll.
INLINKS_INTEREST_PUBLISH_LIMIT = 10_000
# Private-cache database attempts include the initial call.
INLINKS_DB_ATTEMPTS = 3
INLINKS_DB_RETRY_DELAYS_SECONDS = (0.1, 0.5)
INLINKS_DB_FAILURE_MAX_COOLDOWN_SECONDS = 30.0

_RETRYABLE_DB_ERROR_CODES = {
    1040,  # Too many connections.
    1042,  # Unable to connect to the server.
    1205,  # Lock wait timeout.
    1213,  # Deadlock victim.
    1969,  # MariaDB statement timeout.
    2002,  # Local socket connection failure.
    2003,  # TCP connection failure.
    2006,  # Server has gone away.
    2013,  # Connection lost during a query.
    3024,  # MySQL statement timeout.
}
_AMBIGUOUS_DB_ERROR_CODES = {2006, 2013}
_T = TypeVar("_T")

cache = EvaluationCache(events=RedisEventBus.from_env())


@dataclass(slots=True)
class InlinksPipelineStats:
    interest_changed: int = 0
    counts_changed: int = 0
    graph_updated: int = 0
    evaluated: int = 0
    published: int = 0


def _trace_records(
    qids: list[str],
    *,
    event_type: str,
    details: dict[str, object] | None = None,
) -> list[ItemTraceRecord]:
    return [
        ItemTraceRecord(
            qid=qid,
            event_type=event_type,
            worker_name="inlinks",
            details=details,
        )
        for qid in qids
    ]


def _graph_fetched_details(inlinks: Sequence[str]) -> dict[str, object]:
    details: dict[str, object] = {
        "graph_size": len(inlinks),
    }
    if len(inlinks) <= 5:
        details["inlinks"] = list(inlinks)
    return details


def _published_item_qids_details(*, item_inlinks: Sequence[str], published_qids: set[str]) -> dict[str, object]:
    published_item_qids = [
        qid for qid in item_inlinks if qid in published_qids]
    details: dict[str, object] = {
        "published_qid_count": len(published_item_qids),
    }
    if len(published_item_qids) <= 5:
        details["published_qids"] = published_item_qids
    return details


def _interest_started_details(entry) -> dict[str, object]:
    details: dict[str, object] = {
        "interest_type": "inlinks",
        "source": "interest",
    }
    if entry is None:
        return details
    if entry.inlinks_count is not None:
        details["prior_inlinks_count"] = int(entry.inlinks_count)
    if entry.n3_inlinks is not None:
        details["prior_n3_inlinks"] = int(entry.n3_inlinks)
        details["prior_n3_inlinks_label"] = str(entry.n3_inlinks)
    return details


async def _emit_trace(
    qids: list[str],
    *,
    event_type: str,
    details: dict[str, object] | None = None,
    error_message: str,
) -> None:
    trace = getattr(cache, "item_trace", None)
    if not qids or trace is None or not getattr(trace, "enabled", True):
        return
    try:
        await trace.record_events(
            _trace_records(qids, event_type=event_type, details=details)
        )
    except Exception:
        logger.exception(error_message)


def _count_timeout_details(*, qid_count: int) -> dict[str, object]:
    return {
        "qid_count": int(qid_count),
        "source": "count_inlinks",
        "timeout": True,
    }


def _graph_timeout_details(*, qid_count: int) -> dict[str, object]:
    return {
        "qid_count": int(qid_count),
        "source": "graph_fetch",
        "timeout": True,
    }


async def _emit_trace_records(
    records: list[ItemTraceRecord],
    *,
    error_message: str,
) -> None:
    trace = getattr(cache, "item_trace", None)
    if not records or trace is None or not getattr(trace, "enabled", True):
        return
    try:
        await trace.record_events(records)
    except Exception:
        logger.exception(error_message)


async def _get_inlinks_n12_many(qids: list[str]) -> dict[str, NotabilityLevel]:
    qid_nums: list[int] = []
    qid_lookup: dict[int, str] = {}
    for qid in qids:
        if not (isinstance(qid, str) and qid.startswith("Q") and qid[1:].isdigit()):
            continue
        qid_num = int(qid[1:])
        if qid_num in qid_lookup:
            continue
        qid_nums.append(qid_num)
        qid_lookup[qid_num] = qid

    if not qid_nums:
        return {}

    chunk_size = 500
    levels: dict[str, NotabilityLevel] = {}
    async with cache._connect() as db:
        for start in range(0, len(qid_nums), chunk_size):
            chunk = qid_nums[start: start + chunk_size]
            values_sql = " UNION ALL ".join(
                ["SELECT ? AS qid", *(["SELECT ?"] * (len(chunk) - 1))]
            )
            cursor = await db.execute(
                f"""
                WITH qids AS (
                    {values_sql}
                )
                SELECT
                    q.qid,
                    ce.qid,
                    ce.n1,
                    ce.n2a,
                    ce.n2b
                FROM qids q
                LEFT JOIN content_evaluation ce
                  ON ce.qid = q.qid
                ORDER BY q.qid
                """,
                chunk,
            )
            for row in await cursor.fetchall():
                qid_num = int(row[0])
                qid_text = qid_lookup.get(qid_num)
                if qid_text is None:
                    continue
                if row[1] is None:
                    levels[qid_text] = NotabilityLevel.UNKNOWN
                    continue

                n1 = NotabilityLevel(
                    int(row[2])) if row[2] is not None else NotabilityLevel.UNKNOWN
                n2a = NotabilityLevel(
                    int(row[3])) if row[3] is not None else NotabilityLevel.UNKNOWN
                n2b = NotabilityLevel(
                    int(row[4])) if row[4] is not None else NotabilityLevel.UNKNOWN
                n2 = deduce_n2(n2a, n2b)
                levels[qid_text] = max(n1, n2)

    return levels


async def _list_interest_inlinks_rows(limit: int | None = None) -> list[tuple[str, int, int | None, int | None, int | None]]:
    return await inlinks_db_read.list_pubsub_inlinks_targets_with_state(cache, limit=limit)


async def _write_zero_evaluations(
    rows: Sequence[tuple[str, int]],
    *,
    observed_at: int,
) -> None:
    if not rows:
        return

    await cache.upsert_inlinks_many(
        [
            SimpleNamespace(
                qid=qid,
                n3_inlinks=NotabilityLevel.NONE,
                inlinks_count=count,
                inlinks_last_evaluated=observed_at,
            )
            for qid, count in rows
        ]
    )
    await _emit_trace_records(
        [
            ItemTraceRecord(
                qid=qid,
                event_type="results_written",
                worker_name="inlinks",
                details={
                    "n3_inlinks": int(NotabilityLevel.NONE),
                    "n3_inlinks_label": str(NotabilityLevel.NONE),
                    "inlinks_count": count,
                    "inlinks_last_evaluated": observed_at,
                },
            )
            for qid, count in rows
        ],
        error_message="Item trace emit failed while writing zero inlinks results",
    )


async def _write_strong_evaluations(
    rows: Sequence[tuple[str, int]],
    *,
    observed_at: int,
) -> None:
    if not rows:
        return

    await cache.upsert_inlinks_many(
        [
            SimpleNamespace(
                qid=qid,
                n3_inlinks=NotabilityLevel.STRONG,
                inlinks_count=count,
                inlinks_last_evaluated=observed_at,
            )
            for qid, count in rows
        ]
    )
    await _emit_trace_records(
        [
            ItemTraceRecord(
                qid=qid,
                event_type="results_written",
                worker_name="inlinks",
                details={
                    "n3_inlinks": int(NotabilityLevel.STRONG),
                    "n3_inlinks_label": str(NotabilityLevel.STRONG),
                    "inlinks_count": count,
                    "inlinks_last_evaluated": observed_at,
                    "strong_count_threshold": INLINKS_STRONG_COUNT_THRESHOLD,
                },
            )
            for qid, count in rows
        ],
        error_message="Item trace emit failed while writing strong inlinks results",
    )


async def _fetch_graph_candidates(
    pipeline: "InlinksPipeline",
    candidates: list[str],
) -> tuple[bool, int, int, list[str]]:
    changed = False
    refreshed = 0
    observed_at = int(time())
    snapshot = pipeline.blackboard.snapshot()
    batch: list[str] = []
    batch_total_count = 0
    calls = 0
    empty_qids: list[str] = []

    async def flush_batch() -> None:
        nonlocal changed, refreshed, batch, batch_total_count, calls, observed_at
        if not batch:
            return
        processed_batch = list(batch)
        calls += 1
        try:
            await _emit_trace(
                processed_batch,
                event_type="work_claimed",
                error_message="Item trace emit failed while recording inlinks graph work claim",
            )
            contexts = await INLINKS_SOURCE.get_contexts(processed_batch)
        except InlinksReplicaTimeoutError:
            await pipeline._emit_graph_timeout_trace(processed_batch)
            logger.warning(
                "Inlinks graph fetch timed out for %s candidate(s)",
                len(processed_batch),
            )
            batch = []
            batch_total_count = 0
            return
        except Exception:
            logger.exception(
                "Inlinks graph fetch failed for %s candidate(s); dropping batch",
                len(processed_batch),
            )
            batch = []
            batch_total_count = 0
            return

        refreshed += len(batch)
        empty_graphs: list[tuple[str, int]] = []
        for batch_qid in batch:
            context = contexts.get(batch_qid) or {}
            inlinks = list(context.get("inlinks", []))
            truncated = bool(context.get("truncated", False))
            count = len(inlinks)
            current = snapshot.get(batch_qid)
            if truncated and current is not None and current.inlinks_count is not None:
                count = int(current.inlinks_count)
            changed = pipeline.blackboard.record_count(
                batch_qid,
                count,
                observed_at=observed_at,
            ) or changed
            if count <= 0:
                empty_graphs.append((batch_qid, 0))
                continue
            changed = pipeline.blackboard.record_graph(
                batch_qid,
                inlinks,
                observed_at=observed_at,
                truncated=truncated,
            ) or changed
        for empty_qid, count in empty_graphs:
            empty_qids.append(empty_qid)
            changed = pipeline.blackboard.record_empty_graph(
                empty_qid,
                observed_at=observed_at,
            ) or changed
        logger.info(
            "Inlinks graph chunk processed %s candidate(s): %s graph(s), %s empty graph(s)",
            len(processed_batch),
            len(processed_batch) - len(empty_graphs),
            len(empty_graphs),
        )
        print(
            f"Inlinks graph_fetcher chunk: candidates={len(processed_batch)}, graphs={len(processed_batch) - len(empty_graphs)}, empty_graphs={len(empty_graphs)}")
        write_ok, _ = await pipeline._run_db_operation(
            "graph_zero_write",
            lambda: _write_zero_evaluations(
                empty_graphs, observed_at=observed_at),
            qid_count=len(empty_graphs),
            replay_safe=True,
        )
        if empty_graphs and not write_ok:
            logger.warning(
                "Inlinks graph fetch retained %s empty result(s) only in memory after dropping the cache write",
                len(empty_graphs),
            )

        if batch:
            non_empty_qids = [batch_qid for batch_qid in batch if batch_qid not in {
                qid for qid, _count in empty_graphs}]
            if non_empty_qids:
                await _emit_trace_records(
                    [
                        ItemTraceRecord(
                            qid=qid,
                            event_type="graph_fetched",
                            worker_name="inlinks",
                            details=_graph_fetched_details(
                                list((contexts.get(qid) or {}).get("inlinks", []))
                            ),
                        )
                        for qid in non_empty_qids
                    ],
                    error_message="Item trace emit failed while recording inlinks graphs",
                )
        if empty_graphs:
            await _emit_trace_records(
                [
                    ItemTraceRecord(
                        qid=qid,
                        event_type="graph_fetched",
                        worker_name="inlinks",
                        details={"graph_size": 0, "empty_graph": True},
                    )
                    for qid, _count in empty_graphs
                ],
                error_message="Item trace emit failed while recording inlinks graphs",
            )
        if processed_batch or empty_graphs:
            pipeline.stats.graph_updated += 1
            pipeline.graph_updated.set()
        batch = []
        batch_total_count = 0

    for qid in candidates:
        entry = snapshot.get(qid)
        if entry is None or entry.inlinks_count is None or entry.inlinks_count <= 0:
            continue
        count = int(entry.inlinks_count)
        if batch and batch_total_count + count > 10_000:
            await flush_batch()
        batch.append(qid)
        batch_total_count += count
        if batch_total_count >= 10_000:
            await flush_batch()

    await flush_batch()

    return changed, refreshed, calls, empty_qids


class InlinksPipeline:
    def __init__(self) -> None:
        self.blackboard = InlinksBlackboard()
        self.interest_changed = asyncio.Event()
        self.counts_changed = asyncio.Event()
        self.graph_changed = asyncio.Event()
        self.graph_updated = asyncio.Event()
        self._stop = asyncio.Event()
        self._interest_loaded = False
        self.stats = InlinksPipelineStats()
        self._last_published_qids: tuple[str, ...] = ()
        self._count_slow_horses: dict[str, int] = {}
        self._db_failure_counts: dict[str, int] = {}
        self._dependency_levels: dict[str, NotabilityLevel] = {}

    def stop(self) -> None:
        self._stop.set()

    async def _sleep_or_stop(self, seconds: float) -> float:
        start_time = int(time())
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)
        except TimeoutError:
            pass
        return int(time()) - start_time

    async def _wait_or_tick(self, event: asyncio.Event, seconds: float) -> bool:
        try:
            start_time = int(time())
            await asyncio.wait_for(event.wait(), timeout=seconds)
        except TimeoutError:
            return False, int(time()) - start_time
        wait_time = int(time()) - start_time
        event.clear()
        return True, wait_time

    @staticmethod
    def _db_error_code(exc: BaseException) -> int | None:
        current: BaseException | None = exc
        while current is not None:
            if isinstance(current, pymysql.MySQLError) and current.args:
                code = current.args[0]
                if isinstance(code, int):
                    return code
            current = current.__cause__ or current.__context__
        return None

    async def _run_db_operation(
        self,
        operation: str,
        call: Callable[[], Awaitable[_T]],
        *,
        qid_count: int = 0,
        replay_safe: bool,
    ) -> tuple[bool, _T | None]:
        """Run private-cache work without allowing a DB failure to kill a stage."""
        for attempt in range(1, INLINKS_DB_ATTEMPTS + 1):
            try:
                result = await call()
            except pymysql.MySQLError as exc:
                code = self._db_error_code(exc)
                retryable = code in _RETRYABLE_DB_ERROR_CODES
                if code in _AMBIGUOUS_DB_ERROR_CODES and not replay_safe:
                    retryable = False
                if retryable and attempt < INLINKS_DB_ATTEMPTS:
                    delay_index = min(
                        attempt - 1, len(INLINKS_DB_RETRY_DELAYS_SECONDS) - 1
                    )
                    base_delay = INLINKS_DB_RETRY_DELAYS_SECONDS[delay_index]
                    delay = base_delay * random.uniform(0.8, 1.2)
                    logger.warning(
                        "Inlinks DB operation retrying: operation=%s qids=%s attempt=%s/%s error_code=%s delay=%.3f",
                        operation,
                        qid_count,
                        attempt,
                        INLINKS_DB_ATTEMPTS,
                        code,
                        delay,
                    )
                    await asyncio.sleep(delay)
                    continue

                failures = self._db_failure_counts.get(operation, 0) + 1
                self._db_failure_counts[operation] = failures
                cooldown = min(
                    INLINKS_DB_FAILURE_MAX_COOLDOWN_SECONDS,
                    float(2 ** min(failures - 1, 5)),
                )
                logger.error(
                    "Inlinks DB operation dropped: operation=%s qids=%s attempts=%s error_code=%s replay_safe=%s cooldown=%.1f",
                    operation,
                    qid_count,
                    attempt,
                    code,
                    replay_safe,
                    cooldown,
                    exc_info=True,
                )
                await asyncio.sleep(cooldown)
                return False, None
            else:
                self._db_failure_counts.pop(operation, None)
                return True, result

        raise AssertionError("unreachable")

    def _count_slow_horse_weight(self, qid: str) -> int:
        return max(0, int(self._count_slow_horses.get(qid, 0)))

    def _record_count_timeout(self, qids: Sequence[str]) -> None:
        weight = max(1, len(qids))
        for qid in qids:
            self._count_slow_horses[qid] = self._count_slow_horse_weight(qid) + weight

    def _clear_count_slow_horses(self, qids: Sequence[str]) -> None:
        for qid in qids:
            self._count_slow_horses.pop(qid, None)

    def _select_count_candidates(self, candidates: Sequence[str]) -> tuple[list[str], list[str]]:
        selected: list[str] = []
        dropped: list[str] = []
        slow_budget = INLINKS_COUNT_SLOW_HORSE_BUDGET
        for qid in candidates:
            if len(selected) >= INLINKS_COUNT_BATCH_SIZE:
                break
            slow_weight = self._count_slow_horse_weight(qid)
            if slow_weight > 0:
                if slow_weight > slow_budget:
                    dropped.append(qid)
                    continue
                slow_budget -= slow_weight
            selected.append(qid)
        if not selected and candidates:
            fallback_qid = min(
                candidates,
                key=lambda qid: (self._count_slow_horse_weight(qid), qid),
            )
            selected.append(fallback_qid)
            if fallback_qid in dropped:
                dropped.remove(fallback_qid)
            logger.info(
                "Inlinks count refresh forced a slow-horse fallback candidate to avoid stalling: %s(weight=%s)",
                fallback_qid,
                self._count_slow_horse_weight(fallback_qid),
            )
        if dropped:
            logger.warning(
                "Inlinks count refresh dropped slow-horse candidate(s) from this batch: %s",
                ", ".join(f"{qid}(weight={self._count_slow_horse_weight(qid)})" for qid in dropped),
            )
        return selected, dropped

    async def _emit_count_timeout_trace(self, qids: Sequence[str]) -> None:
        if not qids:
            return
        await _emit_trace_records(
            [
                ItemTraceRecord(
                    qid=qid,
                    event_type="count_timed_out",
                    worker_name="inlinks",
                    details=_count_timeout_details(qid_count=len(qids)),
                )
                for qid in qids
            ],
            error_message="Item trace emit failed while recording inlinks count timeouts",
        )

    async def _emit_graph_timeout_trace(self, qids: Sequence[str]) -> None:
        if not qids:
            return
        await _emit_trace_records(
            [
                ItemTraceRecord(
                    qid=qid,
                    event_type="graph_timed_out",
                    worker_name="inlinks",
                    details=_graph_timeout_details(qid_count=len(qids)),
                )
                for qid in qids
            ],
            error_message="Item trace emit failed while recording inlinks graph timeouts",
        )

    async def interest_fetcher(self) -> None:
        with sql_audit_scope(worker_name="inlinks", task_name="inlinks.interest_fetcher", phase="interest_fetcher"):
            while not self._stop.is_set():
                try:
                    start_time = int(time())
                    observed_at = int(time())
                    read_ok, rows = await self._run_db_operation(
                        "interest_read",
                        _list_interest_inlinks_rows,
                        replay_safe=True,
                    )
                    if not read_ok or rows is None:
                        continue
                    interest_changed, new_qids = self.blackboard.apply_interest_rows(
                        rows, observed_at=observed_at)
                    self._interest_loaded = True
                    pruned_qids = self.blackboard.prune_stale_interest(
                        stale_after_seconds=INLINKS_INTEREST_GRACE_SECONDS,
                        observed_at=observed_at,
                    )
                    changed = interest_changed or bool(pruned_qids)
                    if new_qids:
                        snapshot = self.blackboard.snapshot()
                        await _emit_trace_records(
                            [
                                ItemTraceRecord(
                                    qid=qid,
                                    event_type="interest_started",
                                    worker_name="inlinks",
                                    details=_interest_started_details(
                                        snapshot.get(qid)),
                                )
                                for qid in new_qids
                            ],
                            error_message="Item trace emit failed while recording inlinks interest",
                        )
                    if pruned_qids:
                        await _emit_trace(
                            list(pruned_qids),
                            event_type="interest_expired",
                            details={
                                "interest_type": "inlinks",
                                "source": "interest",
                            },
                            error_message="Item trace emit failed while recording inlinks interest expiry",
                        )
                    if interest_changed or pruned_qids:
                        self.stats.interest_changed += 1
                        logger.info(
                            "Inlinks interest updated: %s active target(s), %s change event(s) seen",
                            len(rows),
                            self.stats.interest_changed,
                        )
                        self.interest_changed.set()
                    if changed:
                        self.graph_changed.set()
                    print(
                        f"Inlinks interest_fetcher: changed={changed}, qids={len(rows)}, new_qids={len(new_qids)}, expired_qids={len(pruned_qids)}, duration={int(time()) - start_time}")
                except Exception:
                    logger.exception("Inlinks interest_fetcher failed")
                sleep_time = await self._sleep_or_stop(INLINKS_POLL_SECONDS)
                print(f"Inlinks interest_fetcher: sleep_time={sleep_time}")

    async def counts_fetcher(self) -> None:
        with sql_audit_scope(worker_name="inlinks", task_name="inlinks.counts_fetcher", phase="counts_fetcher"):
            while not self._stop.is_set():
                start_time = int(time())
                wait_result = await self._wait_or_tick(self.interest_changed, INLINKS_COUNTS_WAIT_SECONDS)
                wait_time = wait_result[1] if isinstance(wait_result, tuple) else 0
                candidates = self.blackboard.count_candidates(
                    stale_after_seconds=INLINKS_COUNTS_REFRESH_SECONDS)
                if not candidates:
                    continue
                selected_candidates, dropped_candidates = self._select_count_candidates(candidates)
                if not selected_candidates:
                    continue

                changed = False
                refreshed = 0
                calls = 0
                counts_seen = 0
                zero_count = 0
                dropped = len(candidates) - len(selected_candidates)
                if dropped:
                    logger.info(
                        "Inlinks count refresh deferred %s candidate(s) because the slow-horse budget was exhausted",
                        dropped,
                    )
                for start in range(0, len(selected_candidates), INLINKS_COUNT_BATCH_SIZE):
                    chunk = selected_candidates[start:start + INLINKS_COUNT_BATCH_SIZE]
                    try:
                        await _emit_trace(
                            list(chunk),
                            event_type="count_work_claimed",
                            error_message="Item trace emit failed while recording inlinks count work claim",
                        )
                        counts, _timings = await INLINKS_SOURCE.count_inlinks(chunk)
                        print(
                            f"Inlinks counts_fetcher: fetched counts: {_timings}")
                        self._clear_count_slow_horses(chunk)
                    except InlinksReplicaTimeoutError:
                        self._record_count_timeout(chunk)
                        await self._emit_count_timeout_trace(chunk)
                        logger.warning(
                            "Inlinks counts_fetcher timed out for %s candidate(s); slow-horse weight=%s",
                            len(chunk),
                            sum(self._count_slow_horses.values()),
                        )
                        continue
                    except Exception:
                        logger.exception("Inlinks counts_fetcher failed")
                        continue
                    calls += 1
                    refreshed += len(chunk)
                    observed_at = int(time())
                    strong_rows: list[tuple[str, int]] = []
                    zero_rows: list[tuple[str, int]] = []
                    for qid, count in counts.items():
                        counts_seen += 1
                        count_value = int(count)
                        if count_value <= 0:
                            zero_count += 1
                            changed = self.blackboard.record_count(
                                qid, count_value, observed_at=observed_at) or changed
                            self.blackboard.mark_evaluated(
                                qid,
                                observed_at=observed_at,
                                n3_inlinks=NotabilityLevel.NONE,
                            )
                            zero_rows.append((qid, count_value))
                            continue
                        if count_value >= INLINKS_STRONG_COUNT_THRESHOLD:
                            strong_rows.append((qid, count_value))
                            continue
                        changed = self.blackboard.record_count(
                            qid, count_value, observed_at=observed_at) or changed
                    logger.info(
                        "Inlinks count chunk processed %s candidate(s): %s count(s), %s strong(s), %s zero(s)",
                        len(chunk),
                        len(counts),
                        len(strong_rows),
                        len(zero_rows),
                    )
                    print(
                        f"Inlinks counts_fetcher chunk: candidates={len(chunk)}, counts={len(counts)}, strongs={len(strong_rows)}, zeroes={len(zero_rows)}")
                    strong_write_ok, _ = await self._run_db_operation(
                        "count_strong_write",
                        lambda: _write_strong_evaluations(
                            strong_rows,
                            observed_at=observed_at,
                        ),
                        qid_count=len(strong_rows),
                        replay_safe=True,
                    )
                    if strong_write_ok:
                        for strong_qid, strong_count in strong_rows:
                            changed = self.blackboard.record_count(
                                strong_qid,
                                strong_count,
                                observed_at=observed_at,
                            ) or changed
                            self.blackboard.mark_evaluated(
                                strong_qid,
                                observed_at=observed_at,
                                n3_inlinks=NotabilityLevel.STRONG,
                            )
                    await self._run_db_operation(
                        "count_zero_write",
                        lambda: _write_zero_evaluations(
                            zero_rows,
                            observed_at=observed_at,
                        ),
                        qid_count=len(zero_rows),
                        replay_safe=True,
                    )
                    await _emit_trace_records(
                        [
                            ItemTraceRecord(
                                qid=qid,
                                event_type="count_fetched",
                                worker_name="inlinks",
                                details={"count": int(count)},
                            )
                            for qid, count in counts.items()
                            if int(count) > 0
                        ],
                        error_message="Item trace emit failed while recording inlinks counts",
                    )
                if changed:
                    self.stats.counts_changed += 1
                    logger.info(
                        "Inlinks count refresh updated %s candidate(s); change event %s",
                        refreshed,
                        self.stats.counts_changed,
                    )
                    self.counts_changed.set()
                    self.graph_changed.set()
                if refreshed:
                    self.graph_updated.set()
                logger.info(
                    "Inlinks count refresh finished: %s candidate(s) examined, %s count(s) observed, %s zero(s), %s chunk(s)",
                    refreshed,
                    counts_seen,
                    zero_count,
                    calls,
                )
                print(
                    f"Inlinks counts_fetcher: changed={changed}, refreshed={refreshed}, counts={counts_seen}, zeroes={zero_count}, calls={calls}, wait_time={wait_time}, duration={int(time()) - start_time - wait_time}")

    async def graph_fetcher(self) -> None:
        with sql_audit_scope(worker_name="inlinks", task_name="inlinks.graph_fetcher", phase="graph_fetcher"):
            while not self._stop.is_set():
                start_time = int(time())
                wait_result = await self._wait_or_tick(self.graph_changed, INLINKS_GRAPH_WAIT_SECONDS)
                wait_time = wait_result[1] if isinstance(wait_result, tuple) else 0
                candidates = self.blackboard.graph_candidates(
                    stale_after_seconds=INLINKS_GRAPH_REFRESH_SECONDS)
                if not candidates:
                    continue

                changed, refreshed, calls, _empty_qids = await _fetch_graph_candidates(self, candidates)
                if changed:
                    logger.info(
                        "Inlinks graph refresh examined %s candidate(s)",
                        refreshed,
                    )
                logger.info(
                    "Inlinks graph refresh finished: %s candidate(s) examined, %s chunk(s)",
                    refreshed,
                    calls,
                )
                print(
                    f"Inlinks graph_fetcher: changed={changed}, refreshed={refreshed}, calls={calls}, wait_time={wait_time}, duration={int(time()) - start_time - wait_time}")

    @staticmethod
    def _evaluate_target(
        qid: str,
        inlinks: list[str],
        cached_levels: dict[str, NotabilityLevel],
        *,
        truncated: bool = False,
    ) -> tuple[NotabilityLevel, NotabilityLevel, list[str]]:
        if not inlinks:
            return NotabilityLevel.NONE, NotabilityLevel.NONE, []

        best_level = NotabilityLevel.NONE
        unresolved = False
        unknown_inlinks: list[str] = []
        for inlink in inlinks:
            if direct_source_kind(inlink):
                return NotabilityLevel.STRONG, NotabilityLevel.STRONG, []
            cached_level = cached_levels.get(inlink)
            if cached_level is None:
                unresolved = True
                continue
            if cached_level == NotabilityLevel.STRONG:
                return NotabilityLevel.STRONG, NotabilityLevel.STRONG, []
            if cached_level == NotabilityLevel.UNKNOWN:
                unresolved = True
                unknown_inlinks.append(inlink)
                continue
            best_level = max(best_level, cached_level)

        if unresolved and best_level == NotabilityLevel.NONE:
            return NotabilityLevel.UNKNOWN, best_level, unknown_inlinks
        if unresolved:
            return NotabilityLevel.UNKNOWN, best_level, unknown_inlinks
        # If we did not download all inlinks for this target, and it's not strong, mark it as unknown.
        if truncated and best_level != NotabilityLevel.STRONG:
            return NotabilityLevel.UNKNOWN, best_level, unknown_inlinks
        return best_level, best_level, []

    async def evaluator(self) -> None:
        with sql_audit_scope(worker_name="inlinks", task_name="inlinks.evaluator", phase="evaluator"):
            while not self._stop.is_set():
                start_time = int(time())
                wait_result = await self._wait_or_tick(self.graph_updated, INLINKS_EVALUATION_WAIT_SECONDS)
                wait_time = wait_result[1] if isinstance(wait_result, tuple) else 0
                entries = self.blackboard.evaluation_candidates(
                    stale_after_seconds=INLINKS_EVALUATION_REFRESH_SECONDS)
                if not entries:
                    continue

                for entry in entries:
                    await _emit_trace(
                        [entry.qid],
                        event_type="evaluation_attempted",
                        details={
                            "loaded_inlinks_count": len(entry.inlinks),
                            "truncated": bool(getattr(entry, "graph_truncated", False)),
                        },
                        error_message="Item trace emit failed while recording inlinks evaluation attempts",
                    )
                all_inlinks: list[str] = []
                for entry in entries:
                    all_inlinks.extend(content_dependencies(entry.inlinks))
                unique_inlinks = []
                seen = set()
                for qid in all_inlinks:
                    if qid in seen:
                        continue
                    seen.add(qid)
                    unique_inlinks.append(qid)
                missing_inlinks = [
                    qid for qid in unique_inlinks if qid not in self._dependency_levels
                ]
                if missing_inlinks:
                    read_ok, loaded_levels = await self._run_db_operation(
                        "evaluation_content_read",
                        lambda: _get_inlinks_n12_many(missing_inlinks),
                        qid_count=len(missing_inlinks),
                        replay_safe=True,
                    )
                    if not read_ok or loaded_levels is None:
                        continue
                    self._dependency_levels.update(loaded_levels)
                cached_levels = {
                    qid: self._dependency_levels.get(
                        qid, NotabilityLevel.UNKNOWN
                    )
                    for qid in unique_inlinks
                }

                updates: list[SimpleNamespace] = []
                update_details: list[tuple[NotabilityLevel, list[str]]] = []
                delete_qids: list[str] = []
                parked_unknown_qids: list[str] = []
                observed_at = int(time())
                for entry in entries:
                    level, best_level, unknown_inlinks = self._evaluate_target(
                        entry.qid,
                        list(entry.inlinks),
                        cached_levels,
                        truncated=bool(getattr(entry, "graph_truncated", False)),
                    )
                    if level == NotabilityLevel.UNKNOWN:
                        parked_unknown_qids.append(entry.qid)
                        if getattr(entry, "n3_inlinks", None) not in {
                            None,
                            NotabilityLevel.UNKNOWN,
                        }:
                            delete_qids.append(entry.qid)
                        continue
                    updates.append(
                        SimpleNamespace(
                            qid=entry.qid,
                            n3_inlinks=level,
                            inlinks_count=(
                                entry.inlinks_count if entry.inlinks_count is not None else len(entry.inlinks)
                            ),
                            inlinks_last_evaluated=observed_at,
                        )
                    )
                    update_details.append((best_level, unknown_inlinks))
                if updates:
                    write_ok, _ = await self._run_db_operation(
                        "evaluation_write",
                        lambda: cache.upsert_inlinks_many(updates),
                        qid_count=len(updates),
                        replay_safe=True,
                    )
                    if not write_ok:
                        continue
                    for update in updates:
                        self.blackboard.mark_evaluated(
                            update.qid,
                            observed_at=observed_at,
                            n3_inlinks=update.n3_inlinks,
                        )
                    self.stats.evaluated += len(updates)
                    logger.info(
                        "Inlinks evaluation wrote %s update(s); total evaluated %s",
                        len(updates),
                        self.stats.evaluated,
                    )
                    await _emit_trace_records(
                        [
                            ItemTraceRecord(
                                qid=update.qid,
                                event_type="results_written",
                                worker_name="inlinks",
                                details={
                                    "n3_inlinks": int(update.n3_inlinks),
                                    "n3_inlinks_label": str(update.n3_inlinks),
                                    "inlinks_count": None if update.inlinks_count is None else int(update.inlinks_count),
                                    "inlinks_last_evaluated": int(update.inlinks_last_evaluated),
                                    **(
                                        {
                                            "best_level": int(best_level),
                                            "best_level_label": str(best_level),
                                            "unknown_inlinks": unknown_inlinks,
                                        }
                                        if update.n3_inlinks == NotabilityLevel.UNKNOWN
                                        else {}
                                    ),
                                },
                            )
                            for update, (best_level, unknown_inlinks) in zip(
                                updates, update_details, strict=True
                            )
                        ],
                        error_message="Item trace emit failed while writing inlinks updates",
                    )
                if delete_qids:
                    delete_ok, _ = await self._run_db_operation(
                        "evaluation_unknown_delete",
                        lambda: cache.delete_inlinks_many(delete_qids),
                        qid_count=len(delete_qids),
                        replay_safe=True,
                    )
                    if delete_ok:
                        logger.info(
                            "Inlinks evaluation marked %s item(s) unknown", len(delete_qids))
                    else:
                        parked_unknown_qids = [
                            qid
                            for qid in parked_unknown_qids
                            if qid not in delete_qids
                        ]
                for qid in parked_unknown_qids:
                    self.blackboard.mark_evaluated(
                        qid,
                        observed_at=observed_at,
                        n3_inlinks=NotabilityLevel.UNKNOWN,
                    )

                print(
                    f"Inlinks evaluation: wrote={len(updates)}, deleted={len(delete_qids)}, wait_time={wait_time}, duration={int(time()) - start_time - wait_time}")

    async def interest_publisher(self) -> None:
        with sql_audit_scope(worker_name="inlinks", task_name="inlinks.interest_publisher", phase="interest_publisher"):
            manager = None
            while manager is None and not self._stop.is_set():
                manager_ok, manager = await self._run_db_operation(
                    "interest_publisher_setup",
                    lambda: cache.interest.create_interest_manager(
                        worker_id="inlinks",
                        priority=1,
                        # This publisher emits dependency content interest for items that
                        # are needed to resolve inlinks evaluation.
                        wants_content=True,
                        wants_inlinks=False,
                        change_loader=_get_inlinks_n12_many,
                    ),
                    replay_safe=True,
                )
                if not manager_ok:
                    manager = None
            if manager is None:
                return
            sessions: dict[str, Any] = {}
            session_inlinks: dict[str, tuple[str, ...]] = {}
            last_reconciled_at = time()
            try:
                while not self._stop.is_set():
                    start_time = int(time())
                    qids = self.blackboard.interest_candidates(
                        limit=INLINKS_INTEREST_PUBLISH_LIMIT,
                    )
                    snapshot = self.blackboard.snapshot()
                    desired_targets = set(qids)
                    for target_qid in list(sessions):
                        entry = snapshot.get(target_qid)
                        if target_qid in desired_targets and entry is not None and content_dependencies(entry.inlinks):
                            continue
                        await sessions.pop(target_qid).close()
                        session_inlinks.pop(target_qid, None)

                    trace_records: list[ItemTraceRecord] = []
                    published_qids = set(self.blackboard.all_inlinks())
                    for target_qid in qids:
                        entry = snapshot.get(target_qid)
                        inlinks = content_dependencies(entry.inlinks) if entry else ()
                        if not inlinks:
                            continue
                        session = sessions.get(target_qid)
                        if session is None:
                            session = manager.create_session(
                                notification_key=target_qid
                            )
                            sessions[target_qid] = session
                        if session_inlinks.get(target_qid) == inlinks:
                            continue
                        await session.replace(list(inlinks))
                        session_inlinks[target_qid] = inlinks
                        details = _published_item_qids_details(
                            item_inlinks=inlinks,
                            published_qids=published_qids,
                        )
                        if details["published_qid_count"]:
                            trace_records.append(
                                ItemTraceRecord(
                                    qid=target_qid,
                                    event_type="interest_published",
                                    worker_name="inlinks",
                                    details=details,
                                )
                            )
                    if trace_records:
                        await _emit_trace_records(
                            trace_records,
                            error_message="Item trace emit failed while recording inlinks published interest",
                        )

                    self._last_published_qids = tuple(qids)
                    now = time()
                    if now - last_reconciled_at >= INLINKS_EVALUATION_RECONCILE_SECONDS:
                        dirtied = False
                        for target_qid in sessions:
                            for dependency_qid in session_inlinks.get(
                                target_qid, ()
                            ):
                                self._dependency_levels.pop(
                                    dependency_qid, None
                                )
                            dirtied = (
                                self.blackboard.mark_evaluation_dirty(target_qid)
                                or dirtied
                            )
                        if dirtied:
                            self.graph_updated.set()
                        last_reconciled_at = now

                    self.stats.published += 1
                    notification = await manager.wait_for_session_updates(
                        INLINKS_POLL_SECONDS
                    )
                    if notification is not None:
                        changed_session, updates = notification
                        for dependency_qid, level in updates.items():
                            self._dependency_levels[dependency_qid] = (
                                level
                                if isinstance(level, NotabilityLevel)
                                else NotabilityLevel.UNKNOWN
                            )
                        target_qid = changed_session.notification_key
                        if (
                            target_qid is not None
                            and self.blackboard.mark_evaluation_dirty(target_qid)
                        ):
                            self.graph_updated.set()
                    print(
                        f"Inlinks interest_publisher: published={len(qids)}, sessions={len(sessions)}, notified={notification is not None}, duration={int(time()) - start_time}")
            except Exception:
                logger.exception("Inlinks interest_publisher failed")
                raise
            finally:
                for session in sessions.values():
                    try:
                        await session.close()
                    except Exception:
                        logger.exception(
                            "Inlinks interest publisher session close failed"
                        )
                try:
                    await manager.close()
                except Exception:
                    logger.exception("Inlinks interest publisher manager close failed")

    async def _wait_for_spare_capacity(self) -> bool:
        # Existing subscribers can stay active indefinitely. Yield to pending
        # replica work, without waiting for every subscription to disappear.
        while not self._stop.is_set():
            if (self._interest_loaded
                    and not self.blackboard.count_candidates(stale_after_seconds=INLINKS_COUNTS_REFRESH_SECONDS)
                    and not self.blackboard.graph_candidates(stale_after_seconds=INLINKS_GRAPH_REFRESH_SECONDS)):
                return True
            await self._sleep_or_stop(1)
        return False

    async def _backfill_batch(self, qids: list[str]) -> int:
        # Never put these targets or their dependencies on the publisher's board.
        counts, _ = await INLINKS_SOURCE.count_inlinks(qids)
        updates = []
        graphs = []
        for qid, count in counts.items():
            if 0 < count < INLINKS_STRONG_COUNT_THRESHOLD:
                graphs.append(qid)
                continue
            updates.append(SimpleNamespace(
                qid=qid, inlinks_count=count, inlinks_last_evaluated=int(time()),
                n3_inlinks=NotabilityLevel.NONE if count == 0 else NotabilityLevel.STRONG,
            ))

        # Keep each graph read within the live pipeline's 10,000-link budget.
        chunk_size = 10_000 // INLINKS_STRONG_COUNT_THRESHOLD
        for start in range(0, len(graphs), chunk_size):
            if not await self._wait_for_spare_capacity():
                return 0
            contexts = await INLINKS_SOURCE.get_contexts(graphs[start:start + chunk_size])
            dependencies = dict.fromkeys(
                dep for ctx in contexts.values() for dep in content_dependencies(ctx["inlinks"])
            )
            levels = await _get_inlinks_n12_many(list(dependencies)) if dependencies else {}
            for qid, ctx in contexts.items():
                links = ctx["inlinks"]
                truncated = ctx.get("truncated", False)
                level, _, _ = self._evaluate_target(qid, links, levels, truncated=truncated)
                if level != NotabilityLevel.UNKNOWN:
                    updates.append(SimpleNamespace(
                        qid=qid, n3_inlinks=level, inlinks_last_evaluated=int(time()),
                        inlinks_count=counts[qid] if truncated else len(links),
                    ))
        if updates:
            await cache.upsert_inlinks_many(updates, only_unknown=True)
        return len(updates)

    async def backfill(self) -> None:
        with sql_audit_scope(worker_name="inlinks", task_name="inlinks.backfill", phase="backfill"):
            scan = InlinksBackfill(cache)
            limit = INLINKS_COUNT_BATCH_SIZE
            while await self._wait_for_spare_capacity():
                try:
                    started = monotonic()
                    qids = await scan.select(limit, self.blackboard.snapshot())
                    if not qids:
                        await self._sleep_or_stop(1)
                        continue
                    if not await self._wait_for_spare_capacity():
                        return
                    resolved = await self._backfill_batch(qids)
                    logger.info(
                        "Inlinks backfill: attempted=%d resolved=%d cursor=%s elapsed=%.2fs",
                        len(qids), resolved, scan.position, monotonic() - started,
                    )
                    limit = min(limit * 2, INLINKS_COUNT_BATCH_SIZE)
                    await self._sleep_or_stop(1)
                except InlinksReplicaTimeoutError:
                    # Replay smaller windows. A single slow target can wait for the next sweep.
                    logger.warning("Inlinks backfill timed out at %s (limit=%d)", scan.position, limit)
                    if limit > 1:
                        scan = InlinksBackfill(cache)
                        limit = max(1, limit // 2)
                    await self._sleep_or_stop(5)
                except Exception:
                    logger.exception("Inlinks backfill failed; resuming from last checkpoint")
                    scan = InlinksBackfill(cache)
                    await self._sleep_or_stop(30)

    async def run(self) -> InlinksPipelineStats:
        with sql_audit_scope(worker_name="inlinks", task_name="inlinks.run", phase="run"):
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(
                    self.interest_fetcher(), name="inlinks.interest_fetcher")
                tasks.create_task(
                    self.counts_fetcher(), name="inlinks.counts_fetcher")
                tasks.create_task(
                    self.graph_fetcher(), name="inlinks.graph_fetcher")
                tasks.create_task(
                    self.evaluator(), name="inlinks.evaluator")
                tasks.create_task(self.backfill(), name="inlinks.backfill")
                tasks.create_task(
                    self.interest_publisher(), name="inlinks.interest_publisher")
            return self.stats


async def run_inlinks_pass(limit: int | None = None) -> int:
    with sql_audit_scope(worker_name="inlinks", task_name="inlinks.run_inlinks_pass", phase="run_inlinks_pass"):
        pipeline = InlinksPipeline()
        rows = await _list_interest_inlinks_rows(limit=limit)
        if not rows:
            return 0

        qids = [qid for qid, *_rest in rows]
        pipeline.blackboard.apply_interest_rows(rows, observed_at=int(time()))
        snapshot = pipeline.blackboard.snapshot()
        immediate_qids: set[str] = set()
        await _emit_trace_records(
            [
                ItemTraceRecord(
                    qid=qid,
                    event_type="interest_started",
                    worker_name="inlinks",
                    details=_interest_started_details(snapshot.get(qid)),
                )
                for qid in qids
            ],
            error_message="Item trace emit failed while recording inlinks interest",
        )

        count_candidates = pipeline.blackboard.count_candidates(
            stale_after_seconds=0)
        if limit is not None:
            count_candidates = count_candidates[:limit]
        count_candidates, dropped_candidates = pipeline._select_count_candidates(count_candidates)
        if count_candidates:
            await _emit_trace(
                list(count_candidates),
                event_type="count_work_claimed",
                error_message="Item trace emit failed while recording inlinks count work claim",
            )
            try:
                counts, _timings = await INLINKS_SOURCE.count_inlinks(count_candidates)
            except InlinksReplicaTimeoutError:
                await pipeline._emit_count_timeout_trace(count_candidates)
                logger.warning(
                    "Inlinks pass count query timed out for %s candidate(s)",
                    len(count_candidates),
                )
                counts = {}
            observed_at = int(time())
            strong_rows: list[tuple[str, int]] = []
            for qid, count in counts.items():
                count_value = int(count)
                if count_value <= 0:
                    immediate_qids.add(qid)
                    pipeline.blackboard.record_count(
                        qid, count_value, observed_at=observed_at)
                    pipeline.blackboard.mark_evaluated(
                        qid,
                        observed_at=observed_at,
                        n3_inlinks=NotabilityLevel.NONE,
                    )
                    continue
                if count_value >= INLINKS_STRONG_COUNT_THRESHOLD:
                    strong_rows.append((qid, count_value))
                    pipeline.blackboard.record_count(
                        qid, count_value, observed_at=observed_at)
                    pipeline.blackboard.mark_evaluated(
                        qid,
                        observed_at=observed_at,
                        n3_inlinks=NotabilityLevel.STRONG,
                    )
                    continue
                pipeline.blackboard.record_count(
                    qid, count_value, observed_at=observed_at)
            await _write_strong_evaluations(
                strong_rows,
                observed_at=observed_at,
            )
            await _write_zero_evaluations(
                [(qid, int(count))
                 for qid, count in counts.items() if int(count) <= 0],
                observed_at=observed_at,
            )
            await _emit_trace_records(
                [
                    ItemTraceRecord(
                        qid=qid,
                        event_type="count_fetched",
                        worker_name="inlinks",
                        details={"count": int(count)},
                    )
                    for qid, count in counts.items()
                    if int(count) > 0
                ],
                error_message="Item trace emit failed while recording inlinks counts",
            )
            logger.info(
                "Inlinks pass counted %s candidate(s): %s count(s), %s zero(s)",
                len(count_candidates),
                len(counts),
                sum(1 for count in counts.values() if int(count) <= 0),
            )

        graph_candidates = pipeline.blackboard.graph_candidates(
            stale_after_seconds=0)
        if limit is not None:
            graph_candidates = graph_candidates[:limit]
        if graph_candidates:
            _, _refreshed, _calls, empty_qids = await _fetch_graph_candidates(pipeline, graph_candidates)
            immediate_qids.update(empty_qids)

        entries = pipeline.blackboard.evaluation_candidates(
            stale_after_seconds=INLINKS_EVALUATION_REFRESH_SECONDS)
        if limit is not None:
            entries = entries[:limit]
        if immediate_qids:
            entries = [entry for entry in entries if entry.qid not in immediate_qids]
        if not entries:
            return len(qids)

        for entry in entries:
            await _emit_trace(
                [entry.qid],
                event_type="evaluation_attempted",
                details={
                    "loaded_inlinks_count": len(entry.inlinks),
                    "truncated": bool(getattr(entry, "graph_truncated", False)),
                },
                error_message="Item trace emit failed while recording inlinks evaluation attempts",
            )
        all_inlinks: list[str] = []
        for entry in entries:
            all_inlinks.extend(content_dependencies(entry.inlinks))
        unique_inlinks: list[str] = []
        seen: set[str] = set()
        for qid in all_inlinks:
            if qid in seen:
                continue
            seen.add(qid)
            unique_inlinks.append(qid)
        cached_levels = await _get_inlinks_n12_many(unique_inlinks) if unique_inlinks else {}

        updates: list[SimpleNamespace] = []
        update_details: list[tuple[NotabilityLevel, list[str]]] = []
        delete_qids: list[str] = []
        for entry in entries:
            level, best_level, unknown_inlinks = pipeline._evaluate_target(
                entry.qid,
                list(entry.inlinks),
                cached_levels,
                truncated=bool(getattr(entry, "graph_truncated", False)),
            )
            if level == NotabilityLevel.UNKNOWN:
                if entry.n3_inlinks not in {
                    None,
                    NotabilityLevel.UNKNOWN,
                }:
                    delete_qids.append(entry.qid)
                pipeline.blackboard.mark_evaluated(
                    entry.qid,
                    observed_at=int(time()),
                    n3_inlinks=level,
                )
                continue
            updates.append(
                SimpleNamespace(
                    qid=entry.qid,
                    n3_inlinks=level,
                    inlinks_count=(
                        entry.inlinks_count if entry.inlinks_count is not None else len(entry.inlinks)
                    ),
                    inlinks_last_evaluated=int(time()),
                )
            )
            update_details.append((best_level, unknown_inlinks))
            pipeline.blackboard.mark_evaluated(
                entry.qid,
                observed_at=updates[-1].inlinks_last_evaluated,
                n3_inlinks=level,
            )
        if updates:
            await cache.upsert_inlinks_many(updates)
            await cache.item_trace.record_events(
                [
                    ItemTraceRecord(
                        qid=update.qid,
                        event_type="results_written",
                        worker_name="inlinks",
                        details={
                            "n3_inlinks": int(update.n3_inlinks),
                            "n3_inlinks_label": str(update.n3_inlinks),
                            "inlinks_count": None if update.inlinks_count is None else int(update.inlinks_count),
                            "inlinks_last_evaluated": int(update.inlinks_last_evaluated),
                            **(
                                {
                                    "best_level": int(best_level),
                                    "best_level_label": str(best_level),
                                    "unknown_inlinks": unknown_inlinks,
                                }
                                if update.n3_inlinks == NotabilityLevel.UNKNOWN
                                else {}
                            ),
                        },
                    )
                    for update, (best_level, unknown_inlinks) in zip(
                        updates, update_details, strict=True
                    )
                ]
            )
        if delete_qids:
            await cache.delete_inlinks_many(delete_qids)
        return len(entries)


async def run_inlinks_pipeline() -> InlinksPipelineStats:
    with sql_audit_scope(worker_name="inlinks", task_name="inlinks.run_inlinks_pipeline", phase="run_inlinks_pipeline"):
        pipeline = InlinksPipeline()
        return await pipeline.run()
