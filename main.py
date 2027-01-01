from __future__ import annotations

import argparse
import cProfile
import asyncio
import io
import logging
import json
import os
import random
import signal
import subprocess
import sys
import time
from collections import deque
from html import escape as html_escape
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4
from urllib.parse import quote as url_quote
import pstats
import httpx

from wd_notability.file_lock import acquire_file_lock
from wd_notability.launcher import (
    DEFAULT_RUNTIME_MANIFEST_PATH,
    DEFAULT_LAUNCH_MEMORY_LIMIT_MB,
    deploy_units,
    launch_units,
    load_runtime_manifest,
    run_units,
    select_units,
    stop_units,
)

RESET_MAIN_CACHE_SOURCES = ("content", "inlinks", "interest")
INLINKS_WORKER_LOCK_TARGET = Path(
    __file__).resolve().parent / "data" / "inlinks_worker"

INLINKS_VISIBLE_LIMIT = 100
INLINKS_WORKER_RUN_INTERVAL_SECONDS = 5.0
RECENT_CHANGES_WORKER_POLL_SECONDS = 60.0
CONTENT_DELETION_LOG_BATCH_SIZE = 200
CONTENT_DELETION_LOG_BATCH_SIZE = CONTENT_DELETION_LOG_BATCH_SIZE
CACHE_OBSERVABILITY_WORKER_RUN_INTERVAL_SECONDS = 60.0
WIKISUB_BLOCK_SIZE = 25_000
WIKISUB_SLEEP_SECONDS = 1.0
WIKISUB_WORKER_POLL_SECONDS = 60.0
WIKISUB_DATABASE = None
WIKISUB_HOST = None
HOLD_INTEREST_DEFAULT_PRIORITY = 10
HOLD_INTEREST_DEFAULT_SLEEP_SECONDS = 60.0
CREATION_BUCKET_REPORT_RETRY_SECONDS = 1.0
CREATOR_BUCKET_WAIT_SECONDS = 1.0
CREATOR_BUCKET_DEFAULT_WINDOW = "10w"
CREATOR_BUCKET_DEFAULT_GROUP_BY = "week"
CREATION_BUCKET_SUBSCRIPTION_CHUNK_SIZE = 5000
LOCAL_API_HTTP_TIMEOUT_SECONDS = 60.0
CREATION_BUCKET_ORDER = (
    "DELETED",
    "REDIRECT",
    "EMPTY",
    "NONE",
    "PARTIAL-WEAK",
    "PARTIAL-STRONG",
    "WEAK",
    "STRONG",
    "NOT-AT-RISK",
    "UNKNOWN",
)
CREATION_BUCKET_REQUEST_FIELDS = ("overall", "is_deleted", "redirect")
CREATOR_BUCKET_BAR_COLORS = {
    "DELETED": "#000000",
    "REDIRECT": "#7b1fa2",
    "EMPTY": "#ffffff",
    "NONE": "#b00020",
    "PARTIAL-WEAK": "repeating-linear-gradient(135deg, #b00020 0, #b00020 8px, #c05d00 8px, #c05d00 16px)",
    "PARTIAL-STRONG": "repeating-linear-gradient(135deg, #b00020 0, #b00020 8px, #1d6f2c 8px, #1d6f2c 16px)",
    "WEAK": "#ffd166",
    "STRONG": "#1b7f2a",
    "NOT-AT-RISK": "#36c",
    "UNKNOWN": "#6c727a",
}


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None:
        return default
    return int(value)


def _env_float(name: str, default: float) -> float:
    value = os.getenv(name)
    if value is None:
        return default
    return float(value)


def _web_default_host() -> str:
    return "0.0.0.0"


def _web_default_port() -> int:
    port = os.getenv("PORT")
    if port is not None:
        return int(port)
    return int(os.getenv("WD_NOTABILITY_WEB_PORT", "8000"))


def _coalesce(value, default):
    return default if value is None else value


def _creation_bucket_chunk_threshold(chunk_size: int) -> int:
    if chunk_size < 1:
        return 1
    return max(1, (chunk_size * 4 + 4) // 5)


async def _run_creation_bucket_queue(
    client: httpx.AsyncClient,
    *,
    qids: list[str],
    bucket_by_qid: dict[str, str],
) -> None:
    if not qids:
        return

    if CREATION_BUCKET_SUBSCRIPTION_CHUNK_SIZE < 1:
        raise ValueError("creation bucket subscription chunk size must be at least 1")

    remaining_qids: deque[str] = deque(qids)
    chunk_size = min(CREATION_BUCKET_SUBSCRIPTION_CHUNK_SIZE, len(qids))
    batch_index = 0

    while remaining_qids:
        current_chunk_qids = [
            remaining_qids.popleft()
            for _ in range(min(chunk_size, len(remaining_qids)))
        ]
        pending_qids: set[str] = set(current_chunk_qids)
        threshold = _creation_bucket_chunk_threshold(len(current_chunk_qids))
        resolved_count = 0
        repack_requested = False
        batch_number = batch_index + 1

        print(
            f"Subscribing chunk {batch_number} with {len(current_chunk_qids)} item(s); "
            f"{len(remaining_qids)} item(s) remain queued...",
            flush=True,
        )

        while pending_qids:
            subscribe_response = await client.post(
                "/subscribe",
                json={
                    "qids": current_chunk_qids,
                    "wanted_fields": list(CREATION_BUCKET_REQUEST_FIELDS),
                    "change_fields": list(CREATION_BUCKET_REQUEST_FIELDS),
                },
            )
            subscribe_response.raise_for_status()
            subscription_id = subscribe_response.json().get("subscription_id")
            if not isinstance(subscription_id, str) or not subscription_id.strip():
                raise ValueError("subscribe response did not include a subscription_id")

            event_path = (
                f"/api/pubsub/sessions/gadget/{subscription_id}/events"
                f"?poll_seconds={CREATION_BUCKET_REPORT_RETRY_SECONDS}"
            )
            async with client.stream("GET", event_path) as stream:
                stream.raise_for_status()
                async for line in stream.aiter_lines():
                    if not line or not line.startswith("data: "):
                        continue
                    try:
                        event = json.loads(line.removeprefix("data: ").strip())
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(event, dict):
                        continue
                    if event.get("event") == "stream_end":
                        break
                    if event.get("event") != "summary_change":
                        continue
                    qid = event.get("qid")
                    if not isinstance(qid, str):
                        continue
                    qid = qid.strip().upper()
                    if qid not in pending_qids:
                        continue
                    bucket = _normalize_creation_bucket(event.get("overall"))
                    if event.get("is_deleted") is True:
                        bucket = "DELETED"
                    elif event.get("redirect") is True:
                        bucket = "REDIRECT"
                    if bucket is None:
                        continue
                    bucket_by_qid[qid] = bucket
                    pending_qids.remove(qid)
                    resolved_count += 1
                    if pending_qids and resolved_count >= threshold:
                        carryover_qids = list(pending_qids)
                        carryover_count = len(carryover_qids)
                        print(
                            f"Chunk {batch_number} reached {resolved_count}/{len(current_chunk_qids)} "
                            f"item(s); repackaging {carryover_count} pending item(s) with "
                            f"{len(remaining_qids)} queued item(s)...",
                            flush=True,
                        )
                        for carryover_qid in reversed(carryover_qids):
                            remaining_qids.appendleft(carryover_qid)
                        pending_qids.clear()
                        repack_requested = True
                        break
            if repack_requested:
                break
            if pending_qids:
                print(
                    f"Chunk {batch_number} still waiting on {len(pending_qids)} item(s)...",
                    flush=True,
                )
                await asyncio.sleep(CREATION_BUCKET_REPORT_RETRY_SECONDS)

        if repack_requested:
            batch_index += 1
            continue

        print(
            f"Collected {resolved_count}/{len(current_chunk_qids)} status update(s) "
            f"for chunk {batch_number}",
            flush=True,
        )
        batch_index += 1
        batch_index += 1


def _parse_period_seconds(value: str, *, allow_zero: bool = False) -> int:
    text = str(value).strip().lower()
    if not text:
        raise ValueError("period must not be empty")

    unit_multipliers = {
        "s": 1,
        "m": 60,
        "h": 60 * 60,
        "d": 24 * 60 * 60,
        "w": 7 * 24 * 60 * 60,
    }
    if text.isdigit():
        seconds = int(text)
    else:
        if len(text) < 2 or text[-1] not in unit_multipliers:
            raise ValueError("period must look like 24h, 90m, or 86400")
        amount_text = text[:-1]
        if not amount_text.isdigit():
            raise ValueError("period must look like 24h, 90m, or 86400")
        seconds = int(amount_text) * unit_multipliers[text[-1]]

    if seconds < 0 or (seconds == 0 and not allow_zero):
        raise ValueError("period must be positive")
    return seconds


def _format_utc_timestamp(value: datetime) -> str:
    return value.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _parse_utc_datetime(value: object) -> datetime | None:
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


def _normalize_group_by(value: object) -> str:
    text = str(value or "").strip().lower()
    if text not in {"day", "week"}:
        raise ValueError("group_by must be either day or week")
    return text


def _resolve_creation_bucket_window(
    *,
    start: str | None,
    end: str | None,
    window: str,
    end_offset: str,
) -> tuple[str, str]:
    if bool(start) != bool(end):
        raise ValueError("start and end must be provided together")
    if start and end:
        return start.strip(), end.strip()

    window_seconds = _parse_period_seconds(window)
    end_offset_seconds = _parse_period_seconds(end_offset, allow_zero=True)
    end_dt = datetime.now(UTC) - timedelta(seconds=end_offset_seconds)
    start_dt = end_dt - timedelta(seconds=window_seconds)
    return _format_utc_timestamp(start_dt), _format_utc_timestamp(end_dt)


def _creation_bucket_from_payload(payload: dict[str, object]) -> str | None:
    if payload.get("is_deleted") is True:
        return "DELETED"
    if payload.get("redirect") is True:
        return "REDIRECT"

    overall = payload.get("overall")
    if overall is None:
        return None

    bucket = str(overall).strip().upper().replace("_", "-")
    if bucket == "UNKNOWN":
        return None
    return bucket if bucket in CREATION_BUCKET_ORDER else None


def _normalize_creation_bucket(value: object) -> str | None:
    if value is None:
        return None
    bucket = str(value).strip().upper().replace("_", "-")
    return bucket if bucket in CREATION_BUCKET_ORDER else None


def _floor_creation_group_date(value: datetime, group_by: str) -> datetime:
    d = value.astimezone(UTC)
    d = d.replace(minute=0, second=0, microsecond=0)
    if group_by == "day":
        return d.replace(hour=0)
    if group_by == "week":
        d = d.replace(hour=0)
        return d - timedelta(days=d.weekday())
    raise ValueError(f"unknown group_by: {group_by}")


def _creator_group_label(value: datetime, group_by: str) -> str:
    if group_by == "day":
        return value.strftime("%Y-%m-%d")
    if group_by == "week":
        return f"{value.date().isoformat()} week"
    raise ValueError(f"unknown group_by: {group_by}")


def _bucket_percent(count: int, total: int) -> str:
    return f"{(count / total * 100):.1f}%" if total else "0.0%"


def _creation_bucket_bar(counts: dict[str, int], total: int, *, title: str | None = None) -> str:
    if total <= 0:
        title_attr = f' title="{html_escape(title)}"' if title else ""
        return (
            f'<div{title_attr} style="display:flex;height:0.9em;border:1px solid #ccc;'
            'border-radius:999px;overflow:hidden;background:#fff;"></div>'
        )

    segments: list[str] = []
    for bucket in CREATION_BUCKET_ORDER:
        count = int(counts.get(bucket, 0))
        if count <= 0:
            continue
        width = (count / total) * 100
        background = CREATOR_BUCKET_BAR_COLORS[bucket]
        segment_title = html_escape(f"{bucket}: {count} ({_bucket_percent(count, total)})")
        extra_style = "border-right:1px solid rgba(0,0,0,0.12);" if bucket == "EMPTY" else ""
        segments.append(
            f'<span title="{segment_title}" style="display:block;min-width:0;width:{width:.6f}%;'
            f'background:{background};{extra_style}"></span>'
        )
    title_attr = f' title="{html_escape(title)}"' if title else ""
    return (
        f'<div{title_attr} style="display:flex;height:0.9em;border:1px solid #ccc;'
        f'border-radius:999px;overflow:hidden;background:#fff;">{"".join(segments)}</div>'
    )


def _creation_bucket_details(counts: dict[str, int], total: int) -> str:
    parts: list[str] = []
    for bucket in CREATION_BUCKET_ORDER:
        count = int(counts.get(bucket, 0))
        if count <= 0:
            continue
        parts.append(f"{bucket} {count} ({_bucket_percent(count, total)})")
    return ", ".join(parts) if parts else "No items"


def _format_creator_bucket_report_table(
    *,
    username: str,
    start: str,
    end: str,
    group_by: str,
    groups: list[dict[str, object]],
    total: int,
) -> str:
    summary_counts = {bucket: 0 for bucket in CREATION_BUCKET_ORDER}
    for group in groups:
        counts = group["bucket_counts"]
        for bucket in CREATION_BUCKET_ORDER:
            summary_counts[bucket] += int(counts.get(bucket, 0))

    lines = [
        f"<!-- creator report: {username}; interval: {start} to {end}; group_by: {group_by} -->",
        "{| class=\"wikitable sortable\" style=\"width: 100%; table-layout: fixed;\"",
        f"|+ Creations by {group_by} for {username}",
        "! style=\"width: 42%;\" | Period",
        "! style=\"width: 8rem;\" | Total",
        "! style=\"width: 100%;\" | Bar",
    ]
    for group in sorted(groups, key=lambda group: group["sort_time"], reverse=True):
        label = html_escape(str(group["label"]))
        group_total = int(group["total"])
        counts = group["bucket_counts"]
        details = _creation_bucket_details(counts, group_total)
        bar = _creation_bucket_bar(counts, group_total, title=details)
        lines.append(f"|-\n| {label} || {group_total} || {bar}")

    summary_details = _creation_bucket_details(summary_counts, total)
    summary_bar = _creation_bucket_bar(summary_counts, total, title=summary_details)
    lines.append(f"|-\n! Total !! {total} !! {summary_bar}")
    lines.append("|}")
    return "\n".join(lines)


async def _creator_bucket_report(
    *,
    username: str,
    start: str | None,
    end: str | None,
    window: str,
    end_offset: str,
    group_by: str,
    host: str,
    port: int,
) -> str:
    start_value, end_value = _resolve_creation_bucket_window(
        start=start,
        end=end,
        window=window,
        end_offset=end_offset,
    )
    group_by_value = _normalize_group_by(group_by)
    base_url = f"http://{host}:{int(port)}"

    async with httpx.AsyncClient(
        base_url=base_url,
        timeout=httpx.Timeout(LOCAL_API_HTTP_TIMEOUT_SECONDS, connect=10.0),
        trust_env=False,
    ) as client:
        print(f"Loading creations for {username} from {start_value} to {end_value}...", flush=True)
        response = await client.get(
            "/api/creations",
            params=[
                ("start", start_value),
                ("end", end_value),
                ("creators", username),
            ],
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("creations API returned an unexpected payload")

        items = payload.get("items", [])
        if not isinstance(items, list):
            raise ValueError("creations API returned an unexpected payload")
        creation_by_qid: dict[str, datetime] = {}
        qids: list[str] = []
        seen_qids: set[str] = set()
        for item in items:
            if not isinstance(item, dict):
                continue
            qid = item.get("qid")
            if not isinstance(qid, str):
                continue
            qid = qid.strip().upper()
            if not qid or qid in seen_qids:
                continue
            creation_time = _parse_utc_datetime(item.get("creation_time"))
            if creation_time is None:
                continue
            seen_qids.add(qid)
            qids.append(qid)
            creation_by_qid[qid] = creation_time

        bucket_by_qid: dict[str, str] = {}
        if qids:
            print(
                f"Loaded {len(qids)} creation(s); subscribing in rolling chunks of up to "
                f"{min(CREATION_BUCKET_SUBSCRIPTION_CHUNK_SIZE, len(qids))} item(s)...",
                flush=True,
            )
            await _run_creation_bucket_queue(
                client,
                qids=qids,
                bucket_by_qid=bucket_by_qid,
            )

    groups: dict[str, dict[str, object]] = {}
    for qid in qids:
        bucket = bucket_by_qid.get(qid)
        if bucket is None:
            continue
        creation_time = creation_by_qid.get(qid)
        if creation_time is None:
            continue
        group_time = _floor_creation_group_date(creation_time, group_by_value)
        label = _creator_group_label(group_time, group_by_value)
        group = groups.setdefault(
            label,
            {
                "label": label,
                "sort_time": group_time,
                "bucket_counts": {bucket_name: 0 for bucket_name in CREATION_BUCKET_ORDER},
                "total": 0,
            },
        )
        group["bucket_counts"][bucket] = int(group["bucket_counts"].get(bucket, 0)) + 1
        group["total"] = int(group["total"]) + 1

    sorted_groups = sorted(groups.values(), key=lambda group: group["sort_time"])
    return _format_creator_bucket_report_table(
        username=username,
        start=start_value,
        end=end_value,
        group_by=group_by_value,
        groups=sorted_groups,
        total=sum(int(group["total"]) for group in sorted_groups),
    )


def _format_creation_bucket_table(
    *,
    start: str,
    end: str,
    bucket_counts: dict[str, int],
    total: int,
) -> str:
    lines = [
        f"<!-- creation interval: {start} to {end} -->",
        "{| class=\"wikitable sortable\" style=\"width: 100%; table-layout: fixed;\"",
        "|+ Creation buckets",
        "! style=\"width: 42%;\" | Bucket",
        "! style=\"width: 8rem;\" | Count",
        "! style=\"width: 100%;\" | Percent",
    ]
    for bucket in CREATION_BUCKET_ORDER:
        count = int(bucket_counts.get(bucket, 0))
        percent = f"{(count / total * 100):.1f}%" if total else "0.0%"
        lines.append(f"|-\n| {bucket} || {count} || {percent}")
    total_percent = "100.0%" if total else "0.0%"
    lines.append(f"|-\n! Total !! {total} !! {total_percent}")
    lines.append("|}")
    return "\n".join(lines)


def _runtime_command_variant(command: str) -> str:
    if command in {"launch", "run"}:
        return "dev"
    return "prod"


def _namespace_with_defaults(args: argparse.Namespace, **defaults) -> argparse.Namespace:
    values = vars(args).copy()
    for key, default in defaults.items():
        if values.get(key) is None:
            values[key] = default
    return argparse.Namespace(**values)


def _add_runtime_selection_args(parser: argparse.ArgumentParser, *, action: str) -> None:
    parser.add_argument(
        "--manifest",
        default=None,
        help="Runtime manifest JSON file",
    )
    parser.add_argument(
        "--name",
        action="append",
        dest="names",
        help=f"{action} only the named runtime unit (repeatable)",
    )
    parser.add_argument(
        "--group",
        action="append",
        dest="groups",
        help=f"{action} only runtime units in the named group (repeatable)",
    )


def _add_deploy_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--image",
        default=os.getenv("WD_NOTABILITY_TOOLFORGE_IMAGE",
                          "tools-harbor.wmcloud.org/tool-wd-notability/tool-wd-notability:latest"),
        help="ToolForge image to deploy",
    )
    parser.add_argument(
        "--mount",
        default="none",
        choices=("all", "none"),
        help="ToolForge storage mount mode for deployed jobs",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print ToolForge commands instead of running them",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Deploy selected jobs as one-shot runs instead of scheduled or continuous jobs",
    )


def parse_args() -> argparse.Namespace:
    common_parser = argparse.ArgumentParser(add_help=False)
    common_parser.add_argument(
        "--log-level",
        default=os.getenv("WD_NOTABILITY_LOG_LEVEL", "INFO"),
        help="Root logging level (for example DEBUG, INFO, WARNING, ERROR)",
    )
    common_parser.add_argument(
        "--third-party-log-level",
        default=os.getenv("WD_NOTABILITY_THIRD_PARTY_LOG_LEVEL", "WARNING"),
        help="Logging level for noisy third-party libraries such as httpx",
    )
    common_parser.add_argument(
        "--log-format",
        default=os.getenv(
            "WD_NOTABILITY_LOG_FORMAT",
            "%(asctime)s %(levelname)s %(name)s: %(message)s",
        ),
        help="Logging format string",
    )
    common_parser.add_argument(
        "--log-date-format",
        default=os.getenv("WD_NOTABILITY_LOG_DATE_FORMAT",
                          "%Y-%m-%d %H:%M:%S"),
        help="Logging date format string",
    )
    common_parser.add_argument(
        "--profile",
        action="store_true",
        help="Collect a cProfile run and print the hottest functions on exit",
    )
    common_parser.add_argument(
        "--profile-sort",
        default=os.getenv("WD_NOTABILITY_PROFILE_SORT", "cumulative"),
        help="Sort order for profile output (for example cumulative, time, calls)",
    )
    common_parser.add_argument(
        "--profile-limit",
        type=int,
        default=int(os.getenv("WD_NOTABILITY_PROFILE_LIMIT", "50")),
        help="Maximum number of rows to print from the profile report",
    )
    common_parser.add_argument(
        "--profile-output",
        default=os.getenv("WD_NOTABILITY_PROFILE_OUTPUT", ""),
        help="Write the profile report to this file instead of stdout",
    )
    parser = argparse.ArgumentParser(
        description="wd_notability utilities", parents=[common_parser])
    subparsers = parser.add_subparsers(dest="command", required=True)

    worker_parser = subparsers.add_parser(
        "worker", help="Process content evaluation batches", parents=[common_parser])
    worker_parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of items to process before exiting (0 = run continuously)",
    )
    worker_parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Number of worker coroutines to run",
    )
    worker_parser.add_argument(
        "--poll-seconds",
        type=float,
        default=None,
        help="Delay between empty-batch polls in continuous mode",
    )
    worker_parser.add_argument(
        "--add-new-cache-entries",
        action="store_true",
        default=None,
        help="Allow content to materialize new cache entries from outlinks",
    )
    worker_parser.add_argument(
        "--reload",
        action="store_true",
        help="Restart the worker process when Python files change",
    )
    worker_parser.add_argument(
        "--reload-seconds",
        type=float,
        default=None,
        help="Delay between reload file scans",
    )

    dev_parser = subparsers.add_parser(
        "dev-workers", help="Run the worker pool for development", parents=[common_parser])
    dev_parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Number of worker coroutines to run",
    )
    dev_parser.add_argument(
        "--poll-seconds",
        type=float,
        default=None,
        help="Delay between empty-batch polls in each worker process",
    )
    dev_parser.add_argument(
        "--add-new-cache-entries",
        action="store_true",
        default=None,
        help="Allow content to materialize new cache entries from outlinks",
    )
    dev_parser.add_argument(
        "--reload",
        action="store_true",
        help="Restart all worker processes when Python files change",
    )
    dev_parser.add_argument(
        "--reload-seconds",
        type=float,
        default=None,
        help="Delay between reload file scans",
    )

    inlinks_parser = subparsers.add_parser(
        "inlinks-worker", help="Process unknown inlinks and queue missing N12 work", parents=[common_parser])
    inlinks_parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of candidate qids to process before exiting (0 = run continuously)",
    )
    inlinks_parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Number of candidate qids to process per batch",
    )
    inlinks_parser.add_argument(
        "--run-interval-seconds",
        type=float,
        default=None,
        help="Minimum delay between the start of successive inlinks batches",
    )
    inlinks_parser.add_argument(
        "--reload",
        action="store_true",
        help="Restart the worker process when Python files change",
    )
    inlinks_parser.add_argument(
        "--reload-seconds",
        type=float,
        default=None,
        help="Delay between reload file scans",
    )

    recent_changes_parser = subparsers.add_parser(
        "recent-changes-worker", help="Monitor recent changes and refresh cached revision metadata", parents=[common_parser])
    recent_changes_parser.add_argument(
        "--poll-seconds",
        type=float,
        default=None,
        help="Delay between successive recent changes polls",
    )
    recent_changes_parser.add_argument(
        "--reload",
        action="store_true",
        help="Restart the worker process when Python files change",
    )
    recent_changes_parser.add_argument(
        "--reload-seconds",
        type=float,
        default=None,
        help="Delay between reload file scans",
    )

    revision_creation_parser = subparsers.add_parser(
        "revision-creation-worker",
        help="Backfill creation metadata from revision history",
        parents=[common_parser],
    )
    revision_creation_parser.add_argument(
        "--poll-seconds",
        type=float,
        default=None,
        help="Minimum delay between successive revision backfill batches",
    )
    revision_creation_parser.add_argument(
        "--reload",
        action="store_true",
        help="Restart the worker process when Python files change",
    )
    revision_creation_parser.add_argument(
        "--reload-seconds",
        type=float,
        default=None,
        help="Delay between reload file scans",
    )

    archive_creation_parser = subparsers.add_parser(
        "archive-creation-worker",
        help="Backfill creation metadata from archive history",
        parents=[common_parser],
    )
    archive_creation_parser.add_argument(
        "--poll-seconds",
        type=float,
        default=None,
        help="Minimum delay between successive archive backfill batches",
    )
    archive_creation_parser.add_argument(
        "--reload",
        action="store_true",
        help="Restart the worker process when Python files change",
    )
    archive_creation_parser.add_argument(
        "--reload-seconds",
        type=float,
        default=None,
        help="Delay between reload file scans",
    )

    deletion_monitor_parser = subparsers.add_parser(
        "content-deletion-worker",
        aliases=["content-deletion-worker"],
        help="Monitor deletion logs and refresh cached content metadata",
        parents=[common_parser],
    )
    deletion_monitor_parser.add_argument(
        "--poll-seconds",
        type=float,
        default=None,
        help="Delay between successive deletion-log polls",
    )
    deletion_monitor_parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Number of deletion-log qids to process per batch",
    )
    deletion_monitor_parser.add_argument(
        "--reload",
        action="store_true",
        help="Restart the worker process when Python files change",
    )
    deletion_monitor_parser.add_argument(
        "--reload-seconds",
        type=float,
        default=None,
        help="Delay between reload file scans",
    )

    cache_observability_parser = subparsers.add_parser(
        "cache-observability-worker",
        help="Log cache breakdown snapshots for observability",
        parents=[common_parser],
    )
    cache_observability_parser.add_argument(
        "--run-interval-seconds",
        type=float,
        default=None,
        help="Minimum delay between successive cache observability snapshots",
    )

    wikisub_worker_parser = subparsers.add_parser(
        "wikisub-worker",
        help="Poll wiki subscriber changes and advance the ratchet cache",
        parents=[common_parser],
    )
    wikisub_worker_parser.add_argument(
        "--lookup-cache",
        default=None,
        help="Lookup cache database path",
    )
    wikisub_worker_parser.add_argument(
        "--block-size",
        type=int,
        default=None,
        help="Number of wb_changes_subscription rows to scan per query block",
    )
    wikisub_worker_parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=None,
        help="Pause between query blocks",
    )
    wikisub_worker_parser.add_argument(
        "--poll-seconds",
        type=float,
        default=None,
        help="Delay between successive replica polls",
    )
    wikisub_worker_parser.add_argument(
        "--defaults-file",
        default=None,
        help="Toolforge replica defaults file",
    )
    wikisub_worker_parser.add_argument(
        "--database",
        default=None,
        help="Replica database name",
    )
    wikisub_worker_parser.add_argument(
        "--host",
        default=None,
        help="Replica host",
    )
    wikisub_worker_parser.add_argument(
        "--reload",
        action="store_true",
        help="Restart the worker process when Python files change",
    )
    wikisub_worker_parser.add_argument(
        "--reload-seconds",
        type=float,
        default=None,
        help="Delay between reload file scans",
    )

    launch_parser = subparsers.add_parser(
        "launch", help="Launch manifest-selected runtime units locally", parents=[common_parser])
    _add_runtime_selection_args(launch_parser, action="Launch")
    launch_parser.add_argument(
        "--reload",
        action="store_true",
        help="Restart launched units when Python files change",
    )
    launch_parser.add_argument(
        "--reload-seconds",
        type=float,
        default=None,
        help="Delay between reload file scans",
    )
    launch_parser.add_argument(
        "--memory-limit-mb",
        type=int,
        default=DEFAULT_LAUNCH_MEMORY_LIMIT_MB,
        help="Per-child memory limit for launched workers in MiB (0 disables the cap)",
    )

    run_parser = subparsers.add_parser(
        "run", help="Run manifest-selected one-shot units locally", parents=[common_parser])
    _add_runtime_selection_args(run_parser, action="Run")

    deploy_parser = subparsers.add_parser(
        "deploy", help="Deploy manifest-selected jobs to ToolForge", parents=[common_parser])
    _add_runtime_selection_args(deploy_parser, action="Deploy")
    _add_deploy_args(deploy_parser)

    redeploy_parser = subparsers.add_parser(
        "redeploy",
        aliases=["stop+deploy"],
        help="Stop and then deploy manifest-selected ToolForge jobs",
        parents=[common_parser],
    )
    _add_runtime_selection_args(redeploy_parser, action="Redeploy")
    _add_deploy_args(redeploy_parser)

    stop_parser = subparsers.add_parser(
        "stop", help="Stop manifest-selected ToolForge jobs", parents=[common_parser])
    _add_runtime_selection_args(stop_parser, action="Stop")
    stop_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print ToolForge commands instead of running them",
    )

    publish_notability2_parser = subparsers.add_parser(
        "publish-notability2",
        help="Upload server/static/notability.js to the published notability2 wiki pages",
        parents=[common_parser],
    )
    publish_notability2_parser.add_argument(
        "--source",
        default="server/static/notability.js",
        help="Source JS file to upload",
    )
    publish_notability2_parser.add_argument(
        "--target",
        choices=("prod", "staging"),
        default="staging",
        help="Wiki page target; prod uploads to User:Bovlb/notability2.js",
    )
    publish_notability2_parser.add_argument(
        "--summary",
        default=None,
        help="Edit summary to use for the wiki upload",
    )

    hold_interest_parser = subparsers.add_parser(
        "hold-interest",
        help="Hold interest for a random sample of items until interrupted",
        parents=[common_parser],
    )
    hold_interest_parser.add_argument(
        "--count",
        type=int,
        default=10,
        help="Number of random QIDs to hold interest for",
    )
    hold_interest_parser.add_argument(
        "--max-qid",
        type=int,
        default=1_000_000,
        help="Largest QID number to sample from (Q1..Qmax)",
    )
    hold_interest_parser.add_argument(
        "--priority",
        type=int,
        default=HOLD_INTEREST_DEFAULT_PRIORITY,
        help="Interest priority to write",
    )
    hold_interest_parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=HOLD_INTEREST_DEFAULT_SLEEP_SECONDS,
        help="Poll interval for the SSE event stream",
    )
    hold_interest_parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Optional random seed for repeatable sampling",
    )
    hold_interest_parser.add_argument(
        "--host",
        default="localhost",
        help="Host name for the running web server",
    )
    hold_interest_parser.add_argument(
        "--port",
        type=int,
        default=_web_default_port(),
        help="Port for the running web server",
    )

    history_parser = subparsers.add_parser(
        "creation-history",
        help="Refresh the oldest or missing month in creation history",
        parents=[common_parser],
    )
    history_parser.add_argument("--continuous", action="store_true", help="Cycle through all months")
    history_parser.add_argument("--delay", type=int, default=60, help="Seconds to pause between months")

    creation_buckets_parser = subparsers.add_parser(
        "creation-buckets",
        aliases=["creation-bucket-report"],
        help="Fetch creations for a time window and print bucket counts",
        parents=[common_parser],
    )
    creation_buckets_parser.add_argument(
        "--start",
        default=None,
        help="Absolute UTC start timestamp for the reporting window",
    )
    creation_buckets_parser.add_argument(
        "--end",
        default=None,
        help="Absolute UTC end timestamp for the reporting window",
    )
    creation_buckets_parser.add_argument(
        "--window",
        default="1w",
        help="Window length when start and end are not provided, for example 1w or 7d",
    )
    creation_buckets_parser.add_argument(
        "--end-offset",
        default="0s",
        help="How far before now the window ends when start and end are not provided",
    )
    creation_buckets_parser.add_argument(
        "--host",
        default="localhost",
        help="Host name for the running web server",
    )
    creation_buckets_parser.add_argument(
        "--port",
        type=int,
        default=_web_default_port(),
        help="Port for the running web server",
    )

    creator_buckets_parser = subparsers.add_parser(
        "creator-buckets",
        aliases=["creation-user-buckets"],
        help="Fetch creations for one user and print time-bucket counts",
        parents=[common_parser],
    )
    creator_buckets_parser.add_argument(
        "username",
        help="Creator username to report",
    )
    creator_buckets_parser.add_argument(
        "--start",
        default=None,
        help="Absolute UTC start timestamp for the reporting window",
    )
    creator_buckets_parser.add_argument(
        "--end",
        default=None,
        help="Absolute UTC end timestamp for the reporting window",
    )
    creator_buckets_parser.add_argument(
        "--window",
        default=CREATOR_BUCKET_DEFAULT_WINDOW,
        help="Window length when start and end are not provided, for example 10w or 70d",
    )
    creator_buckets_parser.add_argument(
        "--end-offset",
        default="0s",
        help="How far before now the window ends when start and end are not provided",
    )
    creator_buckets_parser.add_argument(
        "--group-by",
        default=CREATOR_BUCKET_DEFAULT_GROUP_BY,
        choices=("day", "week"),
        help="Bucket the report by day or week",
    )
    creator_buckets_parser.add_argument(
        "--host",
        default="localhost",
        help="Host name for the running web server",
    )
    creator_buckets_parser.add_argument(
        "--port",
        type=int,
        default=_web_default_port(),
        help="Port for the running web server",
    )

    osm_build_parser = subparsers.add_parser(
        "build-osm-cache", help="Build the OSM lookup cache", parents=[common_parser])
    osm_build_parser.add_argument(
        "--output",
        default=None,
        help="Output lookup cache database path",
    )
    osm_build_parser.add_argument(
        "--page-size",
        type=int,
        default=None,
        help="Taginfo rows per page",
    )
    osm_build_parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional max number of accepted QID rows to process (0 = all)",
    )

    sdc_build_parser = subparsers.add_parser(
        "build-sdc-cache", help="Build the SDC lookup cache", parents=[common_parser])
    sdc_build_parser.add_argument(
        "--output",
        default=None,
        help="Output lookup cache database path",
    )
    sdc_build_parser.add_argument(
        "--dump-url",
        default=None,
        help="Commons mediainfo TTL dump URL",
    )
    sdc_build_parser.add_argument(
        "--force",
        action="store_true",
        help="Rebuild even if the remote dump timestamp has not changed",
    )
    sdc_build_parser.add_argument(
        "--progress",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Show a tqdm progress bar while downloading the SDC dump",
    )

    wikisub_build_parser = subparsers.add_parser(
        "build-wikisub-cache", help="Build the wiki-subscriber lookup cache", parents=[common_parser])
    wikisub_build_parser.add_argument(
        "--output",
        default=None,
        help="Output lookup cache database path",
    )
    wikisub_build_parser.add_argument(
        "--block-size",
        type=int,
        default=None,
        help="Number of wb_changes_subscription rows to scan per query block",
    )
    wikisub_build_parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=None,
        help="Pause between query blocks",
    )
    wikisub_build_parser.add_argument(
        "--defaults-file",
        default=None,
        help="Toolforge replica defaults file",
    )
    wikisub_build_parser.add_argument(
        "--database",
        default=None,
        help="Replica database name",
    )
    wikisub_build_parser.add_argument(
        "--host",
        default=None,
        help="Replica host",
    )
    wikisub_build_parser.add_argument(
        "--progress",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Show a tqdm progress bar while scanning blocks",
    )

    namespace_build_parser = subparsers.add_parser(
        "build-namespace-cache",
        help="Build the namespace and site API lookup cache",
        parents=[common_parser],
    )
    namespace_build_parser.add_argument(
        "--output-dir",
        default=None,
        help="Directory where the lookup cache database is written",
    )
    namespace_build_parser.add_argument(
        "--concurrency",
        type=int,
        default=None,
        help="Maximum concurrent namespace requests",
    )
    namespace_build_parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional max number of sites to fetch (0 = all)",
    )
    namespace_build_parser.add_argument(
        "--from-json",
        action="store_true",
        help="Refresh the cache from the checked-in JSON snapshot instead of live siteinfo requests",
    )
    namespace_build_parser.add_argument(
        "--namespaces-json",
        default=None,
        help="Path to the old namespaces JSON cache",
    )
    namespace_build_parser.add_argument(
        "--site-api-urls-json",
        default=None,
        help="Path to the old site API URLs JSON cache",
    )

    property_build_parser = subparsers.add_parser(
        "build-property-cache",
        help="Build the property-instance lookup cache",
        parents=[common_parser],
    )
    property_build_parser.add_argument(
        "--output",
        default=None,
        help="Output lookup cache database path",
    )
    property_build_parser.add_argument(
        "--qid",
        action="append",
        dest="qids",
        help="QID to include (repeatable). Defaults are used if omitted.",
    )
    property_build_parser.add_argument(
        "--delay-seconds",
        type=float,
        default=None,
        help="Delay between SPARQL requests to avoid rate limits",
    )
    property_build_parser.add_argument(
        "--from-json",
        action="store_true",
        help="Refresh the cache from the checked-in JSON snapshot instead of live SPARQL requests",
    )
    property_build_parser.add_argument(
        "--properties-json",
        default=None,
        help="Path to the old property-instance JSON cache",
    )

    reset_main_cache_parser = subparsers.add_parser(
        "reset-main-cache",
        help="Reset the main evaluation cache, or selected sources within it",
        parents=[common_parser],
    )
    reset_main_cache_parser.add_argument(
        "--main-cache",
        default=None,
        help="Main evaluation cache path",
    )
    reset_main_cache_parser.add_argument(
        "--source",
        action="append",
        choices=RESET_MAIN_CACHE_SOURCES,
        default=None,
        help="Reset only the selected source(s) instead of clearing the whole cache; may be repeated",
    )
    reset_main_cache_parser.add_argument(
        "--content-policy-updated-at",
        nargs="?",
        const="now",
        default=None,
        help="Set the content-policy last-modified cutoff to now or to a specific epoch seconds / ISO-8601 timestamp",
    )

    subparsers.add_parser(
        "migrate-main-cache",
        help="Apply explicit, versioned migrations to the main cache",
        parents=[common_parser],
    )
    subparsers.add_parser(
        "migrate-lookup-cache",
        help="Apply explicit, versioned migrations to the lookup cache",
        parents=[common_parser],
    )
    copy_revision_markers_parser = subparsers.add_parser(
        "copy-legacy-revision-markers",
        help="Copy legacy recent-changes revision markers while the old worker is stopped",
        parents=[common_parser],
    )
    copy_revision_markers_parser.add_argument(
        "--restart",
        action="store_true",
        help="Start the copy from the beginning if the legacy worker ran after a previous attempt",
    )

    serve_parser = subparsers.add_parser(
        "serve", help="Run the web server", parents=[common_parser])
    serve_parser.add_argument(
        "--host",
        default=_web_default_host(),
        help="Host interface to bind",
    )
    serve_parser.add_argument(
        "--port",
        type=int,
        default=_web_default_port(),
        help="Port to bind",
    )
    serve_parser.add_argument(
        "--reload",
        action="store_true",
        help="Reload the server when Python files change",
    )
    return parser.parse_args()


def configure_logging(args: argparse.Namespace) -> None:
    level_name = str(getattr(args, "log_level", "INFO")).upper()
    level = getattr(logging, level_name, None)
    if not isinstance(level, int):
        raise ValueError(f"Unknown log level: {args.log_level}")

    third_party_level_name = str(
        getattr(args, "third_party_log_level", "WARNING")).upper()
    third_party_level = getattr(logging, third_party_level_name, None)
    if not isinstance(third_party_level, int):
        raise ValueError(
            f"Unknown third-party log level: {args.third_party_log_level}")

    logging.basicConfig(
        level=level,
        format=getattr(
            args, "log_format", None) or "%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt=getattr(args, "log_date_format", None) or "%Y-%m-%d %H:%M:%S",
    )

    for logger_name in ("httpx", "httpcore", "urllib3", "pymysql"):
        logging.getLogger(logger_name).setLevel(third_party_level)


def _print_profile_report(profile: cProfile.Profile, *, sort_by: str, limit: int, output_path: str | None) -> None:
    if output_path:
        profile.dump_stats(output_path)
        print(f"Profile data written to {output_path}")
        print(f"Run: snakeviz {output_path}")
        return

    stream = io.StringIO()
    stats = pstats.Stats(profile, stream=stream).strip_dirs()
    stats.sort_stats(sort_by).print_stats(limit)
    print(stream.getvalue(), end="")


def _run_profiled(func, *, sort_by: str, limit: int, output_path: str | None) -> None:
    profile = cProfile.Profile()
    try:
        profile.enable()
        func()
    finally:
        profile.disable()
        _print_profile_report(profile, sort_by=sort_by,
                              limit=limit, output_path=output_path)


def _python_files_mtime(root: Path) -> float:
    newest = 0.0
    for path in [root / "main.py", *(root / "wd_notability").rglob("*.py"), *(root / "server").rglob("*.py")]:
        try:
            newest = max(newest, path.stat().st_mtime)
        except FileNotFoundError:
            continue
    return newest


def _start_dev_worker_processes(
    worker_count: int,
    poll_seconds: float,
    *,
    add_new_cache_entries: bool = False,
) -> list[subprocess.Popen]:
    if worker_count < 1:
        return []
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "worker",
        "--workers",
        str(worker_count),
        "--poll-seconds",
        str(poll_seconds),
    ]
    if add_new_cache_entries:
        cmd.append("--add-new-cache-entries")
    print(f"Starting worker process with {worker_count} coroutine(s)")
    return [subprocess.Popen(cmd)]


async def _hold_random_interest(
    *,
    count: int,
    max_qid: int,
    priority: int,
    sleep_seconds: float,
    seed: int | None,
    host: str,
    port: int,
) -> list[str]:
    if count < 1:
        raise ValueError("count must be at least 1")
    if max_qid < 1:
        raise ValueError("max_qid must be at least 1")

    rng = random.Random(seed)
    max_qid = int(max_qid)
    sample_pool = range(1, max_qid + 1)
    sample_size = min(int(count), max_qid)

    base_url = f"http://{host}:{int(port)}"
    async with httpx.AsyncClient(
        base_url=base_url,
        timeout=httpx.Timeout(
            LOCAL_API_HTTP_TIMEOUT_SECONDS,
            connect=10.0,
            read=min(
                300.0,
                max(LOCAL_API_HTTP_TIMEOUT_SECONDS, float(sleep_seconds) * 2),
            ),
        ),
        trust_env=False,
    ) as client:
        selected_qids: list[str] = []
        print("Press Ctrl-C to stop.")
        while True:
            selected_qids = [f"Q{qid}" for qid in rng.sample(sample_pool, sample_size)]
            subscribe_response = await client.post("/subscribe", json={"qids": selected_qids})
            subscribe_response.raise_for_status()
            subscription_id = subscribe_response.json()["subscription_id"]
            print(
                f"Subscribed as gadget/{subscription_id} for {len(selected_qids)} QID(s): "
                f"{', '.join(selected_qids)}"
            )

            event_path = (
                f"/api/pubsub/sessions/gadget/{subscription_id}/events"
                f"?poll_seconds={max(0.1, float(sleep_seconds))}"
            )
            async with client.stream("GET", event_path) as response:
                response.raise_for_status()
            async for line in response.aiter_lines():
                    if line:
                        print(line)
    return selected_qids


async def _creation_bucket_report(
    *,
    start: str | None,
    end: str | None,
    window: str,
    end_offset: str,
    host: str,
    port: int,
) -> str:
    start_value, end_value = _resolve_creation_bucket_window(
        start=start,
        end=end,
        window=window,
        end_offset=end_offset,
    )
    base_url = f"http://{host}:{int(port)}"
    bucket_counts = {bucket: 0 for bucket in CREATION_BUCKET_ORDER}

    async with httpx.AsyncClient(
        base_url=base_url,
        timeout=httpx.Timeout(LOCAL_API_HTTP_TIMEOUT_SECONDS, connect=10.0),
        trust_env=False,
    ) as client:
        response = await client.get("/api/creations", params={"start": start_value, "end": end_value})
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("creations API returned an unexpected payload")

        items = payload.get("items", [])
        qids: list[str] = []
        seen_qids: set[str] = set()
        if isinstance(items, list):
            for item in items:
                if not isinstance(item, dict):
                    continue
                qid = item.get("qid")
                if not isinstance(qid, str):
                    continue
                qid = qid.strip().upper()
                if not qid or qid in seen_qids:
                    continue
                seen_qids.add(qid)
                qids.append(qid)

        pending_qids: set[str] = set(qids)
        while pending_qids:
            subscribe_response = await client.post(
                "/subscribe",
                json={
                    "qids": sorted(pending_qids),
                    "wanted_fields": list(CREATION_BUCKET_REQUEST_FIELDS),
                    "change_fields": list(CREATION_BUCKET_REQUEST_FIELDS),
                },
            )
            subscribe_response.raise_for_status()
            subscription_id = subscribe_response.json().get("subscription_id")
            if not isinstance(subscription_id, str) or not subscription_id.strip():
                raise ValueError("subscribe response did not include a subscription_id")

            event_path = (
                f"/api/pubsub/sessions/gadget/{subscription_id}/events"
                f"?poll_seconds={CREATION_BUCKET_REPORT_RETRY_SECONDS}"
            )
            async with client.stream("GET", event_path) as stream:
                stream.raise_for_status()
                async for line in stream.aiter_lines():
                    if not line or not line.startswith("data: "):
                        continue
                    try:
                        event = json.loads(line.removeprefix("data: ").strip())
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(event, dict):
                        continue
                    if event.get("event") == "stream_end":
                        break
                    if event.get("event") != "summary_change":
                        continue
                    qid = event.get("qid")
                    if not isinstance(qid, str) or qid not in pending_qids:
                        continue
                    bucket = _creation_bucket_from_payload(event)
                    if bucket is None:
                        continue
                    bucket_counts[bucket] += 1
                    pending_qids.remove(qid)
                    if not pending_qids:
                        break

            if pending_qids:
                await asyncio.sleep(CREATION_BUCKET_REPORT_RETRY_SECONDS)

    return _format_creation_bucket_table(
        start=start_value,
        end=end_value,
        bucket_counts=bucket_counts,
        total=len(qids),
    )


def _reloadable_argv() -> list[str]:
    argv = [sys.executable, str(Path(__file__).resolve())]
    skip_next = False
    for index, arg in enumerate(sys.argv[1:]):
        if skip_next:
            skip_next = False
            continue
        if arg == "--reload":
            continue
        if arg == "--reload-seconds":
            skip_next = True
            continue
        if arg.startswith("--reload-seconds="):
            continue
        argv.append(arg)
    return argv


def _run_with_reload(*, reload_seconds: float) -> None:
    root = Path(__file__).resolve().parent
    argv = _reloadable_argv()
    process = subprocess.Popen(argv)
    last_mtime = _python_files_mtime(root)

    try:
        while True:
            time.sleep(max(0.1, reload_seconds))
            returncode = process.poll()
            if returncode is not None:
                print(
                    f"Worker process {process.pid} exited with {returncode}; restarting")
                process = subprocess.Popen(argv)
                last_mtime = _python_files_mtime(root)
                continue

            current_mtime = _python_files_mtime(root)
            if current_mtime > last_mtime:
                print("Python file change detected; restarting worker")
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                process = subprocess.Popen(argv)
                last_mtime = current_mtime
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def _stop_dev_worker_processes(processes: list[subprocess.Popen]) -> None:
    for process in processes:
        if process.poll() is None:
            process.terminate()
    deadline = time.time() + 5
    for process in processes:
        remaining = max(0, deadline - time.time())
        try:
            process.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            process.kill()
    for process in processes:
        if process.poll() is None:
            process.wait()


def run_dev_workers(args: argparse.Namespace) -> None:
    root = Path(__file__).resolve().parent
    worker_count = _coalesce(args.workers, 1)
    poll_seconds = _coalesce(args.poll_seconds, 5.0)
    reload_seconds = _coalesce(args.reload_seconds, 1.0)
    processes = _start_dev_worker_processes(
        worker_count,
        poll_seconds,
        add_new_cache_entries=bool(args.add_new_cache_entries),
    )
    last_mtime = _python_files_mtime(root)

    def stop_all(signum=None, frame=None):
        _stop_dev_worker_processes(processes)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, stop_all)
    signal.signal(signal.SIGINT, stop_all)

    while True:
        time.sleep(max(0.1, reload_seconds))
        for process in processes:
            if process.poll() is not None:
                print(
                    f"Worker process {process.pid} exited with {process.returncode}; restarting all workers")
                _stop_dev_worker_processes(processes)
                processes[:] = _start_dev_worker_processes(
                    worker_count,
                    poll_seconds,
                    add_new_cache_entries=bool(args.add_new_cache_entries),
                )
                last_mtime = _python_files_mtime(root)
                break

        if args.reload:
            current_mtime = _python_files_mtime(root)
            if current_mtime > last_mtime:
                print("Python file change detected; restarting all workers")
                _stop_dev_worker_processes(processes)
                processes[:] = _start_dev_worker_processes(
                    worker_count,
                    poll_seconds,
                    add_new_cache_entries=bool(args.add_new_cache_entries),
                )
                last_mtime = current_mtime


def main():
    args = parse_args()
    configure_logging(args)

    def dispatch() -> None:
        if args.command in {"launch", "run", "deploy", "redeploy", "stop+deploy", "stop"}:
            try:
                manifest = load_runtime_manifest(
                    Path(_coalesce(args.manifest, DEFAULT_RUNTIME_MANIFEST_PATH)),
                    command_variant=_runtime_command_variant(args.command),
                )
                if args.command == "launch":
                    units = select_units(
                        manifest, names=args.names, groups=args.groups, default_groups=("dev",))
                    launch_units(
                        units,
                        defaults_env=manifest.defaults_env,
                        memory_limit_mb=_coalesce(args.memory_limit_mb, DEFAULT_LAUNCH_MEMORY_LIMIT_MB),
                        reload=bool(args.reload),
                        reload_seconds=_coalesce(args.reload_seconds, 1.0),
                    )
                elif args.command == "run":
                    units = select_units(
                        manifest, names=args.names, groups=args.groups, default_groups=("maintenance",))
                    run_units(units, defaults_env=manifest.defaults_env)
                elif args.command == "deploy":
                    units = select_units(
                        manifest, names=args.names, groups=args.groups, default_groups=("toolforge",))
                    deploy_units(
                        units,
                        defaults_env=manifest.defaults_env,
                        image=args.image,
                        mount=args.mount,
                        once=bool(args.once),
                        dry_run=bool(args.dry_run),
                    )
                elif args.command in {"redeploy", "stop+deploy"}:
                    units = select_units(
                        manifest, names=args.names, groups=args.groups, default_groups=("toolforge",))
                    stop_units(units, dry_run=bool(args.dry_run))
                    deploy_units(
                        units,
                        defaults_env=manifest.defaults_env,
                        image=args.image,
                        mount=args.mount,
                        once=bool(args.once),
                        dry_run=bool(args.dry_run),
                    )
                elif args.command == "stop":
                    units = select_units(
                        manifest, names=args.names, groups=args.groups, default_groups=("toolforge",))
                    stop_units(units, dry_run=bool(args.dry_run))
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc
        elif args.command == "publish-notability2":
            from wd_notability.notability_gadget import publish_notability2
            from wd_notability.wikidata_api import WikidataAuthConfig, WikidataSession

            try:
                source_path = Path(args.source)
                if not source_path.is_absolute():
                    source_path = Path(__file__).resolve().parent / source_path
                auth = WikidataAuthConfig.from_env(enabled=True)
                session = WikidataSession(auth=auth)

                async def _publish() -> str:
                    try:
                        return await publish_notability2(
                            source_path=source_path,
                            target=args.target,
                            session=session,
                            summary=args.summary,
                        )
                    finally:
                        await session.close()

                target_path = asyncio.run(_publish())
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc
            print(f"Published notability2 page: {target_path}")
        elif args.command == "hold-interest":
            try:
                asyncio.run(
                    _hold_random_interest(
                        count=args.count,
                        max_qid=args.max_qid,
                        priority=args.priority,
                        sleep_seconds=args.sleep_seconds,
                        seed=args.seed,
                        host=args.host,
                        port=args.port,
                    )
                )
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc
            except KeyboardInterrupt:
                print("Interest holder stopped")
        elif args.command == "creation-history":
            from wd_notability import creation_history
            from wd_notability.evaluation_cache import CACHE as history_cache

            asyncio.run(creation_history.run(history_cache, continuous=args.continuous, delay=args.delay))
        elif args.command in {"creation-buckets", "creation-bucket-report"}:
            try:
                report = asyncio.run(
                    _creation_bucket_report(
                        start=args.start,
                        end=args.end,
                        window=args.window,
                        end_offset=args.end_offset,
                        host=args.host,
                        port=args.port,
                    )
                )
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc
            except KeyboardInterrupt:
                print("Creation bucket report stopped")
            else:
                print(report)
        elif args.command in {"creator-buckets", "creation-user-buckets"}:
            try:
                report = asyncio.run(
                    _creator_bucket_report(
                        username=args.username,
                        start=args.start,
                        end=args.end,
                        window=args.window,
                        end_offset=args.end_offset,
                        group_by=args.group_by,
                        host=args.host,
                        port=args.port,
                    )
                )
            except ValueError as exc:
                raise SystemExit(str(exc)) from exc
            except KeyboardInterrupt:
                print("Creator bucket report stopped")
            else:
                print(report)
        elif args.command == "worker":
            from wd_notability.content.worker import run_worker_pool, work_queued_items

            if _coalesce(args.limit, 0) > 0:
                processed = asyncio.run(
                    work_queued_items(
                        limit=_coalesce(args.limit, 0),
                        add_new_cache_entries=bool(args.add_new_cache_entries),
                    )
                )
                print(f"Processed {processed} content item(s)")
            else:
                if args.reload:
                    _run_with_reload(reload_seconds=_coalesce(
                        args.reload_seconds, 1.0))
                else:
                    try:
                        worker_kwargs = {
                            "add_new_cache_entries": bool(args.add_new_cache_entries),
                        }
                        if args.workers is not None:
                            worker_kwargs["worker_count"] = args.workers
                        if args.poll_seconds is not None:
                            worker_kwargs["poll_seconds"] = args.poll_seconds
                        asyncio.run(run_worker_pool(**worker_kwargs))
                    except KeyboardInterrupt:
                        print("Worker pool stopped")
        elif args.command == "dev-workers":
            run_dev_workers(args)
        elif args.command == "inlinks-worker":
            from wd_notability.inlinks.pipeline import run_inlinks_pass
            from wd_notability.inlinks.worker import (
                INLINKS_VISIBLE_LIMIT,
                INLINKS_WORKER_RUN_INTERVAL_SECONDS,
                INLINKS_WORKER_LOCK_TARGET,
                inlinks_worker_loop,
            )

            if _coalesce(args.limit, 0) > 0:
                with acquire_file_lock(INLINKS_WORKER_LOCK_TARGET):
                    processed = asyncio.run(run_inlinks_pass(
                        limit=_coalesce(args.limit, 0)))
                print(f"Processed {processed} inlinks candidate qid(s)")
            else:
                if args.reload:
                    _run_with_reload(reload_seconds=_coalesce(
                        args.reload_seconds, 1.0))
                else:
                    try:
                        inlinks_kwargs = {
                            "batch_size": _coalesce(args.batch_size, INLINKS_VISIBLE_LIMIT),
                            "run_interval_seconds": _coalesce(
                                args.run_interval_seconds, INLINKS_WORKER_RUN_INTERVAL_SECONDS),
                        }
                        asyncio.run(inlinks_worker_loop(**inlinks_kwargs))
                    except KeyboardInterrupt:
                        print("Inlinks worker stopped")
        elif args.command == "recent-changes-worker":
            from wd_notability.metadata.recent_changes import recent_changes_worker_loop

            if args.reload:
                _run_with_reload(reload_seconds=_coalesce(
                    args.reload_seconds, 1.0))
            else:
                try:
                    recent_changes_kwargs = {}
                    if args.poll_seconds is not None:
                        recent_changes_kwargs["poll_seconds"] = args.poll_seconds
                    asyncio.run(
                    recent_changes_worker_loop(**recent_changes_kwargs)
                )
                except KeyboardInterrupt:
                    print("Recent changes worker stopped")
        elif args.command == "revision-creation-worker":
            from wd_notability.metadata.revision_creation import revision_creation_worker_loop

            if args.reload:
                _run_with_reload(reload_seconds=_coalesce(
                    args.reload_seconds, 1.0))
            else:
                try:
                    revision_kwargs = {}
                    if args.poll_seconds is not None:
                        revision_kwargs["poll_seconds"] = args.poll_seconds
                    asyncio.run(
                        revision_creation_worker_loop(**revision_kwargs)
                    )
                except KeyboardInterrupt:
                    print("Revision creation worker stopped")
        elif args.command == "archive-creation-worker":
            from wd_notability.metadata.archive_creation import archive_creation_worker_loop

            if args.reload:
                _run_with_reload(reload_seconds=_coalesce(
                    args.reload_seconds, 1.0))
            else:
                try:
                    archive_kwargs = {}
                    if args.poll_seconds is not None:
                        archive_kwargs["poll_seconds"] = args.poll_seconds
                    asyncio.run(
                        archive_creation_worker_loop(**archive_kwargs)
                    )
                except KeyboardInterrupt:
                    print("Archive creation worker stopped")
        elif args.command == "content-deletion-worker":
            from wd_notability.metadata.deletion import deletion_monitor_loop

            if args.reload:
                _run_with_reload(reload_seconds=_coalesce(
                    args.reload_seconds, 1.0))
            else:
                try:
                    deletion_kwargs = {}
                    if args.poll_seconds is not None:
                        deletion_kwargs["poll_seconds"] = args.poll_seconds
                    if args.batch_size is not None:
                        deletion_kwargs["batch_size"] = args.batch_size
                    asyncio.run(
                        deletion_monitor_loop(**deletion_kwargs)
                    )
                except KeyboardInterrupt:
                    print("Content deletion monitor stopped")
        elif args.command == "cache-observability-worker":
            from wd_notability.cache_observability import cache_observability_worker_loop

            try:
                cache_observability_kwargs = {}
                if args.run_interval_seconds is not None:
                    cache_observability_kwargs["run_interval_seconds"] = args.run_interval_seconds
                asyncio.run(cache_observability_worker_loop(
                    **cache_observability_kwargs))
            except KeyboardInterrupt:
                print("Cache observability worker stopped")
        elif args.command == "wikisub-worker":
            from wd_notability.external_usage.wiki_subscribers.worker import wikisub_worker_loop

            if args.reload:
                _run_with_reload(reload_seconds=_coalesce(
                    args.reload_seconds, 1.0))
            else:
                try:
                    wikisub_args = _namespace_with_defaults(
                        args,
                        lookup_cache=None,
                        block_size=WIKISUB_BLOCK_SIZE,
                        sleep_seconds=WIKISUB_SLEEP_SECONDS,
                        poll_seconds=WIKISUB_WORKER_POLL_SECONDS,
                        defaults_file=None,
                        database=WIKISUB_DATABASE,
                        host=WIKISUB_HOST,
                    )
                    asyncio.run(
                        wikisub_worker_loop(
                            lookup_cache_path=Path(wikisub_args.lookup_cache) if wikisub_args.lookup_cache is not None else None,
                            block_size=max(1, wikisub_args.block_size),
                            sleep_seconds=max(0.0, wikisub_args.sleep_seconds),
                            poll_seconds=max(0.0, wikisub_args.poll_seconds),
                            args=wikisub_args,
                        )
                    )
                except KeyboardInterrupt:
                    print("Wikisub worker stopped")
        elif args.command == "build-osm-cache":
            from wd_notability.external_usage.osm.builder import OSM_BUILDER

            asyncio.run(
                OSM_BUILDER(
                    Path(args.output) if args.output is not None else None,
                    _coalesce(args.page_size, 999),
                    limit=_coalesce(args.limit, 0),
                )
            )
        elif args.command == "build-sdc-cache":
            from wd_notability.external_usage.sdc.builder import DUMP_URL, SDC_BUILDER

            asyncio.run(
                SDC_BUILDER(
                    Path(args.output) if args.output is not None else None,
                    _coalesce(args.dump_url, DUMP_URL),
                    force=bool(args.force),
                    progress=bool(_coalesce(args.progress, True)),
                )
            )
        elif args.command == "build-wikisub-cache":
            from wd_notability.external_usage.wiki_subscribers.builder import WIKI_SUBSCRIBERS_BUILDER

            wikisub_args = _namespace_with_defaults(
                args,
                output=None,
                block_size=WIKISUB_BLOCK_SIZE,
                sleep_seconds=WIKISUB_SLEEP_SECONDS,
                defaults_file=None,
                database=WIKISUB_DATABASE,
                host=WIKISUB_HOST,
                progress=False,
            )
            asyncio.run(
                WIKI_SUBSCRIBERS_BUILDER(
                    Path(wikisub_args.output) if wikisub_args.output is not None else None,
                    max(1, wikisub_args.block_size),
                    max(0.0, wikisub_args.sleep_seconds),
                    wikisub_args,
                    progress=bool(wikisub_args.progress),
                )
            )
        elif args.command == "build-namespace-cache":
            from wd_notability.external_usage.namespace.builder import NAMESPACE_BUILDER

            asyncio.run(
                NAMESPACE_BUILDER(
                    Path(args.output_dir) if args.output_dir is not None else None,
                    max(1, _coalesce(args.concurrency, 5)),
                    max(0, _coalesce(args.limit, 0)),
                    from_json=bool(args.from_json),
                    namespaces_json=Path(_coalesce(args.namespaces_json, str(Path(__file__).resolve(
                    ).parent / "wd_notability" / "data" / "namespaces_by_site.json"))),
                    site_api_urls_json=Path(_coalesce(args.site_api_urls_json, str(Path(
                        __file__).resolve().parent / "wd_notability" / "data" / "site_api_urls.json"))),
                )
            )
        elif args.command == "build-property-cache":
            from wd_notability.external_usage.property.builder import PROPERTY_BUILDER

            qids = args.qids if args.qids else None
            asyncio.run(
                PROPERTY_BUILDER(
                    Path(args.output) if args.output is not None else None,
                    sorted(set(qids)) if qids else [],
                    _coalesce(args.delay_seconds, 1.0),
                    from_json=bool(args.from_json),
                    properties_json=Path(_coalesce(args.properties_json, str(Path(__file__).resolve(
                    ).parent / "wd_notability" / "data" / "property_instances_by_qid.json"))),
                )
            )
        elif args.command == "reset-main-cache":
            from wd_notability.evaluation_cache import reset_main_cache

            asyncio.run(
                reset_main_cache(
                    Path(args.main_cache) if args.main_cache is not None else None,
                    sources=args.source,
                    content_policy_updated_at=args.content_policy_updated_at,
                )
            )
        elif args.command == "migrate-main-cache":
            from wd_notability.evaluation_cache import EvaluationCache
            from wd_notability.schema_migrations import apply_main_cache_migrations

            applied = asyncio.run(apply_main_cache_migrations(EvaluationCache()))
            if applied:
                print(f"Applied main-cache migration(s): {', '.join(applied)}")
            else:
                print("Main-cache schema is already up to date")
        elif args.command == "migrate-lookup-cache":
            from wd_notability.lookup_backend import create_lookup_backend
            from wd_notability.lookup_schema_migrations import apply_lookup_schema_migrations

            applied = apply_lookup_schema_migrations(create_lookup_backend())
            if applied:
                print(f"Applied lookup-cache migration(s): {', '.join(applied)}")
            else:
                print("Lookup-cache schema is already up to date")
        elif args.command == "copy-legacy-revision-markers":
            from wd_notability.evaluation_cache import EvaluationCache
            from wd_notability.schema_migrations import copy_legacy_revision_markers

            last_qid = asyncio.run(
                copy_legacy_revision_markers(EvaluationCache(), restart=args.restart)
            )
            print(f"Legacy revision marker copy complete (last item ID: {last_qid})")
        elif args.command == "serve":
            import uvicorn

            uvicorn.run(
                "server.app:app",
                host=args.host,
                port=args.port,
                reload=bool(args.reload),
            )

    if args.profile:
        _run_profiled(
            dispatch,
            sort_by=args.profile_sort,
            limit=args.profile_limit,
            output_path=args.profile_output.strip() or None,
        )
    else:
        dispatch()


if __name__ == "__main__":
    main()
