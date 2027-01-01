from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from collections import defaultdict
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from string import Template
from typing import Annotated, Awaitable, Callable
from uuid import uuid4
from urllib.parse import parse_qs

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, Response, StreamingResponse

import server.app as app_module
from wd_notability import creation_cache, creation_history
from wd_notability.content.worker import find_content_qids
from server.schemas import (
    PubSubAddRequest,
    PubSubCreateRequest,
    PubSubRefreshRequest,
    SubscribeRequest,
)
from server.page_renderers import (
    _render_observability_dashboard_html,
    _render_item_trace_html,
    _render_pubsub_debugger_html,
    _render_static_markdown_page,
)
from server.render_helpers import _creation_overall, _render_report_badge
from server.badge_examples import list_badge_examples, render_badge_example_svg
from wd_notability.outreach import OutreachError, OutreachInputError, campaign_events, instructor_events, resolve_outreach_event
from wd_notability.web.navigation import site_navigation
from wd_notability.web.creations import lookup_creator_names as web_lookup_creator_names
from wd_notability.web.creations import lookup_creator_actor_ids as web_lookup_creator_actor_ids
from wd_notability.web.creations import render_creations_dashboard_html as web_render_creations_dashboard_html
from wd_notability.web.outreach_event import render_outreach_event_html
from wd_notability.web.dates import format_api_datetime, parse_api_datetime

router = APIRouter()
STATIC_DIR = Path(__file__).resolve().parent / "static"
CACHE_DIAGNOSTIC_TTL_SECONDS = 300.0
PUBSUB_DEBUG_DEFAULT_LIMIT = 100
PUBSUB_DEBUG_MAX_LIMIT = 1000
_CACHE_DIAGNOSTIC_LOCK = asyncio.Lock()
_CACHE_DIAGNOSTIC_VALUES: dict[str, tuple[int, float, object]] = {}


def _normalize_admin_qid(qid: str) -> str:
    normalized_qid = qid.strip().upper()
    if not normalized_qid or not app_module._is_valid_qid(normalized_qid):
        raise HTTPException(status_code=400, detail="qid must look like Q42")
    return normalized_qid


async def _resolve_creation_metadata_rows(rows) -> dict[str, dict[str, object]]:
    if not rows:
        return {}

    creator_actor_ids = [row.creator_actor_id for row in rows if getattr(row, "creator_actor_id", None) is not None]
    creator_names = await web_lookup_creator_names(list(dict.fromkeys(creator_actor_ids)))
    resolved: dict[str, dict[str, object]] = {}
    for row in rows:
        resolved[row.qid] = {
            "creator": creator_names.get(row.creator_actor_id, "Unknown creator"),
            "creation_time": row.creation_time,
        }
    return resolved


def _parse_creation_window_bound(value: str, *, field_name: str) -> datetime:
    try:
        return parse_api_datetime(value, field_name=field_name)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


def _default_creation_window_bound(value: str) -> datetime:
    # CreationStore defaults are trusted internal MediaWiki timestamps.
    return datetime.strptime(value, "%Y%m%d%H%M%S").replace(tzinfo=UTC)


def _creation_window(start: str | None, end: str | None) -> tuple[str, str]:
    default_start, default_end = app_module.CREATIONS.default_window()
    start_dt = (
        _default_creation_window_bound(default_start)
        if start is None
        else _parse_creation_window_bound(start, field_name="start")
    )
    end_dt = (
        _default_creation_window_bound(default_end)
        if end is None
        else _parse_creation_window_bound(end, field_name="end")
    )
    if start_dt >= end_dt:
        raise HTTPException(status_code=422, detail="start must be earlier than end")
    return format_api_datetime(start_dt), format_api_datetime(end_dt)


async def _cached_cache_diagnostic(
    name: str,
    loader: Callable[[], Awaitable[object]],
) -> object:
    cache_identity = id(app_module.CACHE)
    now = time.monotonic()
    cached = _CACHE_DIAGNOSTIC_VALUES.get(name)
    if cached is not None and cached[0] == cache_identity and now - cached[1] < CACHE_DIAGNOSTIC_TTL_SECONDS:
        return cached[2]

    async with _CACHE_DIAGNOSTIC_LOCK:
        now = time.monotonic()
        cached = _CACHE_DIAGNOSTIC_VALUES.get(name)
        if cached is not None and cached[0] == cache_identity and now - cached[1] < CACHE_DIAGNOSTIC_TTL_SECONDS:
            return cached[2]
        value = await loader()
        _CACHE_DIAGNOSTIC_VALUES[name] = (cache_identity, now, value)
        return value


@router.get("/api/observability")
async def api_observability(
    period: str | None = Query(default="24h"),
    workers: list[str] = Query(default_factory=list),
):
    period_seconds = app_module._parse_observability_period(period)
    until = int(time.time())
    since = until - period_seconds
    worker_filters = [worker.strip() for worker in workers if isinstance(worker, str) and worker.strip()]
    series, workers = await app_module.CACHE.observability.snapshot_views(
        since=since,
        until=until,
        worker_names=worker_filters or None,
    )
    def _is_chartable_field(field: str) -> bool:
        return field in app_module.OBSERVABILITY_FIELD_METADATA or field.startswith("item_trace_events.")

    chartable_fields = {field: points for field, points in series.items() if _is_chartable_field(field)}
    chartable_workers = {
        worker_name: {field: points for field, points in fields.items() if _is_chartable_field(field)}
        for worker_name, fields in workers.items()
    }
    return {
        "period": period if period is not None else "24h",
        "period_seconds": period_seconds,
        "period_label": app_module._format_observability_title(period_seconds),
        "since": since,
        "until": until,
        "fields": chartable_fields,
        "workers": chartable_workers,
        "metrics": app_module._observability_metrics_payload(),
    }


@router.get("/api/item-trace")
async def api_item_trace(
    qid: str | None = Query(default=None),
    since: int | None = Query(default=None),
    until: int | None = Query(default=None),
    event_types: list[str] = Query(default_factory=list),
    workers: list[str] = Query(default_factory=list),
    limit: int | None = Query(default=200),
):
    if not app_module.ITEM_TRACE_ENABLED:
        raise HTTPException(status_code=404, detail="Item trace is disabled")
    trace = await app_module.CACHE.item_trace.list_events(
        qid=qid,
        since=since,
        until=until,
        event_types=event_types or None,
        worker_names=workers or None,
        limit=limit,
    )
    return {
        "qid": qid,
        "since": since,
        "until": until,
        "event_types": event_types,
        "workers": workers,
        "limit": limit,
        "count": len(trace),
        "items": trace,
    }


@router.get("/api/content-candidates")
async def api_content_candidates(
    limit: int = 1000,
):
    qids = await find_content_qids(limit)
    content_reasons = await app_module.CACHE.interest.list_interest_content_candidate_reasons(qids)
    return {
        "limit": limit,
        "count": len(qids),
        "items": [
            {
                "row_number": index,
                "qid": qid,
                "content_reason": content_reasons.get(qid),
            }
            for index, qid in enumerate(qids, start=1)
        ],
    }


@router.get("/api/inlinks-candidates")
async def api_inlinks_candidates(
    limit: int = 1000,
):
    rows = await app_module.CACHE.list_inlinks_work_candidates(limit=limit)
    return {
        "limit": limit,
        "count": len(rows),
        "items": [
            {
                "row_number": index,
                "qid": qid,
                "inlinks_last_evaluated": inlinks_last_evaluated,
                "active_priority": active_priority,
                "is_unknown": is_unknown,
            }
            for index, (qid, inlinks_last_evaluated, active_priority, is_unknown) in enumerate(rows, start=1)
        ],
    }


@router.get("/api/badge-examples")
async def api_badge_examples():
    items = list_badge_examples()
    return {
        "count": len(items),
        "items": items,
    }


@router.get("/api/badge-examples/{example_id}.svg")
async def api_badge_example_svg(example_id: str):
    try:
        svg = render_badge_example_svg(example_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail="Badge example not found") from exc
    return Response(content=svg, media_type="image/svg+xml")


USER_REPORT_BATCH = 500
USER_REPORT_COMPACT_BATCH = 10_000


@router.get("/user", response_class=HTMLResponse)
async def ui_user_report():
    html = (STATIC_DIR / "user-report.html").read_text(encoding="utf-8")
    return HTMLResponse(html.replace("<!-- site-nav -->", site_navigation("/user")))


@router.get("/api/user/badges")
async def api_user_badges(qids: str) -> dict[str, str]:
    ids = qids.split(",")
    if len(ids) > 100 or any(not re.fullmatch(r"Q[1-9][0-9]{0,9}", qid) for qid in ids):
        raise HTTPException(status_code=422, detail="Expected up to 100 comma-separated item IDs")
    snapshots = await app_module.CACHE.get_subscription_snapshots(ids)
    badges = {}
    for qid, snapshot in snapshots.items():
        if snapshot is None or snapshot.evaluation is None:
            continue
        result = snapshot.evaluation
        report = app_module._badge_payload(qid, result, content_stale=snapshot.content_stale)
        report["is_redirect"] = result.is_redirect
        badges[qid] = _render_report_badge(report, qid, qid, svg_only=True)
    return badges


@router.get("/api/user")
async def api_user_report(
    user: str, after: Annotated[int, Query(ge=0)] = 0, compact: bool = False,
    before: Annotated[int | None, Query(ge=0)] = None,
    start: str | None = None, end: str | None = None,
):
    user = app_module._normalize_creator_username(user)
    user = user[:1].upper() + user[1:]
    start_dt = _parse_creation_window_bound(start, field_name="start") if start else None
    end_dt = _parse_creation_window_bound(end, field_name="end") if end else None
    if start_dt and end_dt and start_dt >= end_dt:
        raise HTTPException(status_code=422, detail="start must be earlier than end")
    try:
        actor_id = (await web_lookup_creator_actor_ids([user])).get(user)
        if actor_id is None:
            raise HTTPException(status_code=404, detail="Creator not found in the cache.")
        size = USER_REPORT_COMPACT_BATCH if compact else USER_REPORT_BATCH
        rows = await app_module.CACHE.list_creator_report_rows(
            actor_id, after=after, before=before, limit=size + 1, start=start_dt, end=end_dt,
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    page = rows[:size]
    next_id = int(page[-1][0][1:]) if len(rows) > size else None
    if compact:
        # Avoid FastAPI's per-field encoder on large, JSON-native batches.
        return Response(
            json.dumps({"user": user, "rows": page, "next": next_id}, separators=(",", ":")),
            media_type="application/json",
        )
    return {
        "user": user,
        "items": [
            {"qid": qid, "overall": overall, "created": created, "stale": stale}
            for qid, overall, created, stale in page
        ],
        "next": next_id,
    }


@router.get("/creations/history", response_class=HTMLResponse)
async def ui_creation_history():
    html = (STATIC_DIR / "creation-history.html").read_text(encoding="utf-8")
    return HTMLResponse(html.replace("<!-- site-nav -->", site_navigation("/creations/history")))


@router.get("/api/creations/history")
async def api_creation_history():
    snapshot = await creation_history.read_history(app_module.CACHE)
    if not snapshot["finished"]:
        raise HTTPException(status_code=503, detail="The first monthly summary is not available yet.")
    return snapshot


@router.get("/api/creations")
async def api_creations(
    start: str | None = Query(default=None),
    end: str | None = Query(default=None),
    creators: list[str] = Query(default_factory=list),
    summarize_large: bool = False,
    first_qid: int | None = None,
):
    start, end = _creation_window(start, end)

    # This route is cache-backed on purpose; it must not hit the replica.
    try:
        if summarize_large and not creators:
            page = await creation_cache.creation_dashboard_page(
                app_module.CACHE, datetime.fromisoformat(start).replace(tzinfo=None),
                datetime.fromisoformat(end).replace(tzinfo=None), first_qid,
            )
            if page is not None:
                return page
        creator_filter: list[str] = []
        for creator in creators:
            if not isinstance(creator, str):
                continue
            normalized_creator = app_module._normalize_creator_username(creator)
            if normalized_creator is not None:
                creator_filter.append(normalized_creator)
        creator_actor_ids: list[int] = []
        if creator_filter:
            creator_actor_map = await web_lookup_creator_actor_ids(creator_filter)
            creator_actor_ids = list(dict.fromkeys(
                creator_actor_map[creator]
                for creator in creator_filter
                if creator in creator_actor_map
            ))
            if not creator_actor_ids:
                raise HTTPException(
                    status_code=400,
                    detail=f"No actor IDs found for creators: {creator_filter}",
                )
        rows = await app_module.CACHE.list_creation_metadata(
            start=start,
            end=end,
            creator_actor_ids=creator_actor_ids or None,
        )
        resolved = await _resolve_creation_metadata_rows(rows)
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    items = [
        {
            "qid": row.qid,
            "creator": resolved.get(row.qid, {}).get("creator", "Unknown creator"),
            "creation_time": resolved.get(row.qid, {}).get("creation_time"),
        }
        for row in rows
    ]

    return {
        "start": start,
        "end": end,
        "creators": creators,
        "items": items,
    }


def _event_list_page(report: str, field: str, label: str) -> HTMLResponse:
    template = Template((STATIC_DIR / "instructor.html").read_text(encoding="utf-8"))
    # Toolforge builds normalize file timestamps, so use content to invalidate cached scripts.
    return HTMLResponse(template.substitute(
        navigation=site_navigation(f"/creations/{report.lower()}"),
        report=report, field=field, label=label,
        report_version=hashlib.sha256((STATIC_DIR / "instructor.js").read_bytes()).hexdigest()[:16],
        blocks_version=hashlib.sha256((STATIC_DIR / "editor-blocks.js").read_bytes()).hexdigest()[:16],
    ))


@router.get("/creations/instructor", response_class=HTMLResponse)
async def ui_instructor():
    return _event_list_page("Instructor", "user", "Instructor username")


@router.get("/creations/campaign", response_class=HTMLResponse)
async def ui_campaign():
    return _event_list_page("Campaign", "url", "Outreach Dashboard campaign URL")


@router.get("/api/outreach/campaign")
async def api_campaign(url: str = Query(min_length=1)):
    try:
        return await campaign_events(url)
    except OutreachError as exc:
        raise HTTPException(
            status_code=400 if isinstance(exc, OutreachInputError) else 502, detail=str(exc),
        ) from exc


@router.get("/api/outreach/instructor")
async def api_instructor(user: str = Query(min_length=1)):
    try:
        return await instructor_events(user)
    except OutreachError as exc:
        raise HTTPException(
            status_code=400 if isinstance(exc, OutreachInputError) else 502, detail=str(exc),
        ) from exc


@router.get("/api/outreach/event/summary")
async def api_event_summary(url: str = Query(min_length=1)):
    event = await api_outreach_event(url)
    if not event["start"] or not event["end"]:
        raise HTTPException(status_code=422, detail="Event dates unavailable.")
    start = _parse_creation_window_bound(event["start"], field_name="start")
    end = _parse_creation_window_bound(event["end"], field_name="end")
    if start == end:
        end += timedelta(days=1)
    if start > end:
        raise HTTPException(status_code=422, detail="Invalid event window.")

    editors = [app_module._normalize_creator_username(name) for name in event["editors"]]
    item_ids: dict[str, list[int]] = defaultdict(list)
    try:
        actors = await web_lookup_creator_actor_ids(editors) if editors else {}
        ids = list(set(actors.values()))
        after = 0
        while ids:
            rows = await app_module.CACHE.list_creator_report_rows(
                ids, after=after, limit=USER_REPORT_COMPACT_BATCH, start=start, end=end,
            )
            for qid, bucket, _, _ in rows:
                item_ids[bucket].append(int(qid[1:]))
            if len(rows) < USER_REPORT_COMPACT_BATCH:
                break
            after = int(rows[-1][0][1:])
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return {
        "counts": {bucket: len(ids) for bucket, ids in item_ids.items()},
        "item_ids": item_ids,
        "start": format_api_datetime(start), "end": format_api_datetime(end),
        "editors": editors, "source_url": event["source_url"],
    }


@router.get("/api/outreach/event")
async def api_outreach_event(url: str = Query(min_length=1)):
    try:
        return await resolve_outreach_event(url)
    except OutreachError as exc:
        raise HTTPException(
            status_code=400 if isinstance(exc, OutreachInputError) else 502,
            detail=str(exc),
        ) from exc


@router.get("/api/items/{qid}/signals")
async def api_item_signals(qid: str):
    return await app_module._evaluate_or_404(qid)


@router.get("/api/evaluate/{qid}")
async def api_evaluate_compat(qid: str):
    return await app_module._evaluate_or_404(qid)


@router.get("/api/cache/stats")
async def api_cache_stats():
    return await _cached_cache_diagnostic(
        "stats",
        lambda: app_module.CACHE.stats(),
    )


@router.get("/api/cache/breakdown")
async def api_cache_breakdown():
    return await _cached_cache_diagnostic(
        "breakdown",
        lambda: app_module.CACHE.breakdown(),
    )


@router.delete("/api/admin/items/{qid}/inlinks-cache")
async def api_admin_clear_item_inlinks_cache(qid: str):
    normalized_qid = _normalize_admin_qid(qid)
    deleted = await app_module.CACHE.delete_inlinks_many([normalized_qid])
    return {
        "qid": normalized_qid,
        "cache": "inlinks",
        "deleted": deleted,
    }


@router.delete("/api/admin/items/{qid}/content-cache")
async def api_admin_clear_item_content_cache(qid: str):
    normalized_qid = _normalize_admin_qid(qid)
    deleted = await app_module.CACHE.delete_content_many([normalized_qid])
    return {
        "qid": normalized_qid,
        "cache": "content",
        "deleted": deleted,
    }


@router.get("/api/cache/pubsub-stats")
async def api_cache_pubsub_stats():
    return await _cached_cache_diagnostic(
        "interest_stats",
        lambda: app_module.CACHE.interest.interest_stats(),
    )


@router.get("/api/pubsub/debug")
async def api_pubsub_debug(
    limit: Annotated[int, Query(ge=1, le=PUBSUB_DEBUG_MAX_LIMIT)] = PUBSUB_DEBUG_DEFAULT_LIMIT,
):
    items = await app_module.CACHE.interest.list_interest_items(limit=limit)
    stats = await _cached_cache_diagnostic(
        "interest_stats",
        lambda: app_module.CACHE.interest.interest_stats(),
    )
    return {
        "generated_at": int(time.time()),
        "stats": stats,
        "items": items,
    }


async def _parse_subscribe_request(request: Request) -> SubscribeRequest:
    content_type = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if content_type == "application/json":
        payload = await request.json()
        request_model = SubscribeRequest.model_validate(payload)
        return SubscribeRequest(
            qids=request_model.qids,
            items=request_model.items,
            session_id=request_model.session_id,
            wanted_fields=app_module._validate_pubsub_fields(request_model.wanted_fields),
            change_fields=app_module._validate_pubsub_fields(request_model.change_fields),
        )

    raw_body = await request.body()
    if not raw_body:
        raise HTTPException(status_code=400, detail="subscribe request body must not be empty")

    form = parse_qs(raw_body.decode("utf-8"), keep_blank_values=True)
    session_id = form.get("session_id", [""])[0] or None

    items_raw = form.get("items", [""])[0].strip()
    qids_raw = form.get("qids", [""])[0].strip()
    wanted_fields_raw = form.get("wanted_fields", [""])[0].strip()
    change_fields_raw = form.get("change_fields", [""])[0].strip()
    items: list[dict[str, object]] = []
    qids: list[str] = []
    wanted_fields: list[str] | None = None
    change_fields: list[str] | None = None

    if items_raw:
        parsed_items = json.loads(items_raw)
        if isinstance(parsed_items, list):
            items = [item for item in parsed_items if isinstance(item, dict)]
    elif qids_raw:
        parsed_qids = json.loads(qids_raw)
        if isinstance(parsed_qids, list):
            qids = [str(qid) for qid in parsed_qids]

    if wanted_fields_raw:
        parsed_wanted_fields = json.loads(wanted_fields_raw)
        if isinstance(parsed_wanted_fields, list):
            wanted_fields = [str(field) for field in parsed_wanted_fields]

    if change_fields_raw:
        parsed_change_fields = json.loads(change_fields_raw)
        if isinstance(parsed_change_fields, list):
            change_fields = [str(field) for field in parsed_change_fields]

    wanted_fields = app_module._validate_pubsub_fields(wanted_fields)
    change_fields = app_module._validate_pubsub_fields(change_fields)

    return SubscribeRequest(
        qids=qids,
        items=items,
        session_id=session_id,
        wanted_fields=wanted_fields,
        change_fields=change_fields,
    )


@router.get("/api/worker-queue-stats")
async def api_worker_queue_stats():
    content, deletion, inlinks, recent_changes = await asyncio.gather(
        app_module.content_queue_stats(),
        app_module.deletion_queue_stats(),
        app_module.inlinks_queue_stats(),
        app_module.recent_changes_queue_stats(),
    )
    return {
        "content": content,
        "deletion": deletion,
        "inlinks": inlinks,
        "recent_changes": recent_changes,
    }


@router.get("/observability", response_class=HTMLResponse)
async def observability_page():
    return _render_observability_dashboard_html(app_module.OBSERVABILITY_JS_VERSION)


@router.get("/item-trace", response_class=HTMLResponse)
async def item_trace_page():
    if not app_module.ITEM_TRACE_ENABLED:
        raise HTTPException(status_code=404, detail="Item trace is disabled")
    return _render_item_trace_html(app_module.ITEM_TRACE_JS_VERSION)


@router.get("/pubsub", response_class=HTMLResponse)
async def pubsub_debug_page():
    return _render_pubsub_debugger_html()


# Older report tabs can reconnect with hundreds of thousands of QIDs.
# Leave room for the creations dashboard, which shares this endpoint.
MAX_SUBSCRIPTION_BYTES = 1024 * 1024
MAX_SUBSCRIPTION_ITEMS = 50_000


@router.post("/subscribe")
async def api_subscribe(request: Request):
    length = request.headers.get("content-length")
    if length and int(length) > MAX_SUBSCRIPTION_BYTES:
        raise HTTPException(status_code=413, detail="Subscription exceeds 1 MiB")
    request = await _parse_subscribe_request(request)
    if len(request.qids) + len(request.items) > MAX_SUBSCRIPTION_ITEMS:
        raise HTTPException(status_code=413, detail="Too many subscription items")
    items = app_module._normalize_subscription_items(request)
    if not items:
        raise HTTPException(
            status_code=400, detail="qids must include at least one valid QID")

    qids = list(items)
    print(f"Subscription request for {len(qids)} QIDs")

    subscription_id = request.session_id.strip() if isinstance(
        request.session_id, str) else ""
    if not subscription_id:
        subscription_id = str(app_module.uuid4())

    change_fields = request.change_fields if request.change_fields is not None else request.wanted_fields
    await app_module._store_pubsub_subscription_qids(
        subscription_id,
        qids,
        request.wanted_fields,
        change_fields,
    )

    return {
        "subscription_id": subscription_id,
        "reevaluate": app_module.REVALUATE_ON_SUBSCRIBE,
    }


@router.post("/api/pubsub/sessions/{owner_id}/{session_id}")
async def api_pubsub_create_session(owner_id: str, session_id: str, request: PubSubCreateRequest):
    raise HTTPException(
        status_code=410,
        detail="PubSub session writes are disabled; use the singleton InterestManager path.",
    )


@router.post("/api/pubsub/sessions/{owner_id}/{session_id}/qids")
async def api_pubsub_add_session_qids(owner_id: str, session_id: str, request: PubSubAddRequest):
    raise HTTPException(
        status_code=410,
        detail="PubSub session writes are disabled; use the singleton InterestManager path.",
    )


@router.patch("/api/pubsub/sessions/{owner_id}/{session_id}")
async def api_pubsub_refresh_session(owner_id: str, session_id: str, request: PubSubRefreshRequest):
    raise HTTPException(
        status_code=410,
        detail="PubSub session writes are disabled; use the singleton InterestManager path.",
    )


@router.delete("/api/pubsub/sessions/{owner_id}/{session_id}")
async def api_pubsub_delete_session(owner_id: str, session_id: str):
    raise HTTPException(
        status_code=410,
        detail="PubSub session writes are disabled; use the singleton InterestManager path.",
    )


async def _pubsub_event_stream(
    owner_id: str,
    session_id: str,
    request: Request,
    *,
    after_event_id: int = 0,
    poll_seconds: float = 0.5,
) -> AsyncGenerator[str, None]:
    stream_task = await app_module._register_stream_task()
    deadline = time.monotonic() + app_module.SSE_STREAM_MAX_SECONDS
    subscription_state = await app_module._get_pubsub_subscription_qids(session_id)
    last_seen: dict[str, tuple[object, ...]] = {}
    manager = None
    session = None
    try:
        if subscription_state is None:
            yield app_module._sse_message({
                "event": "primed",
                "owner_id": owner_id,
                "session_id": session_id,
                "qid_count": 0,
            })
            yield app_module._sse_message({
                "event": "stream_end",
                "owner_id": owner_id,
                "session_id": session_id,
            })
            return

        if len(subscription_state) == 3:
            qid_list, wanted_fields, change_fields = subscription_state
        elif subscription_state and all(isinstance(item, str) for item in subscription_state):
            qid_list = list(subscription_state)
            wanted_fields = None
            change_fields = None
        elif len(subscription_state) == 1 and isinstance(subscription_state[0], (list, tuple, set)):
            qid_list = list(subscription_state[0])
            wanted_fields = None
            change_fields = None
        else:
            raise ValueError(
                f"unexpected subscription state shape for {session_id}: {len(subscription_state)}"
            )
        if not qid_list:
            yield app_module._sse_message({
                "event": "primed",
                "owner_id": owner_id,
                "session_id": session_id,
                "qid_count": 0,
            })
            yield app_module._sse_message({
                "event": "stream_end",
                "owner_id": owner_id,
                "session_id": session_id,
            })
            return

        qid_list = sorted(dict.fromkeys(qid_list))
        manager, session, interest_store = await app_module._start_interest_stream(
            owner_id=owner_id,
            session_id=session_id,
            qids=qid_list,
            worker_id=f"{owner_id}:{session_id}",
            priority=10,
            wants_content=True,
            wants_inlinks=True,
        )
        print(
            "Gadget published interest: "
            f"owner_id={owner_id}, "
            f"session_id={session_id}, "
            f"qid_count={len(qid_list)}, "
            "wants_content=True, wants_inlinks=True"
        )
        yield app_module._sse_message({
            "event": "primed",
            "owner_id": owner_id,
            "session_id": session_id,
            "qid_count": len(qid_list),
        })
        yield app_module._sse_message({
            "event": "primed_count",
            "owner_id": owner_id,
            "session_id": session_id,
            "qid_count": len(qid_list),
        })
        compact = bool(wanted_fields and change_fields) and (
            set(wanted_fields) | set(change_fields) <= {"overall", "content_stale"}
        )
        needs_levels = not change_fields or bool(
            set(change_fields).intersection(app_module.LEVEL_FIELD_NAMES) or "levels" in change_fields
        )
        pending_qids = qid_list
        prefetched_snapshots: dict[str, object] | None = None
        next_reconcile = time.monotonic() + app_module.PUBSUB_RECONCILE_SECONDS
        while time.monotonic() < deadline:
            if app_module.SHUTDOWN_EVENT is not None and app_module.SHUTDOWN_EVENT.is_set():
                break
            if await request.is_disconnected():
                break
            qid_batches = [
                pending_qids[
                    start: start + app_module.PUBSUB_GADGET_EVENT_CHUNK_SIZE
                ]
                for start in range(
                    0,
                    len(pending_qids),
                    app_module.PUBSUB_GADGET_EVENT_CHUNK_SIZE,
                )
            ]
            emitted = False
            for batch_index, qid_batch in enumerate(qid_batches):
                if await request.is_disconnected():
                    return
                trace_batch_id = str(uuid4())
                if prefetched_snapshots is not None:
                    snapshots = {
                        qid: prefetched_snapshots.get(qid) for qid in qid_batch
                    }
                else:
                    try:
                        snapshots = await app_module.CACHE.get_subscription_snapshots(qid_batch)
                    except Exception as exc:  # noqa: BLE001
                        print(
                            "Notability stream snapshot lookup failed for "
                            f"subscription {session_id}, batch {batch_index + 1}/{len(qid_batches)}: {exc}"
                        )
                        snapshots = {}

                # The snapshot query has returned and released its connection before
                # any event from this atomic batch is emitted.
                for qid in qid_batch:
                    snapshot = snapshots.get(qid)
                    if snapshot is None or snapshot.evaluation is None:
                        continue
                    cached_result = snapshot.evaluation
                    previous = last_seen.get(qid)
                    levels = cached_result.levels_str if needs_levels else None
                    overall = _creation_overall(cached_result)
                    if compact:
                        current_seen = tuple(
                            overall if field == "overall" else snapshot.content_stale
                            for field in change_fields
                        )
                    elif change_fields:
                        values = {
                            "overall": overall,
                            "content_stale": snapshot.content_stale,
                            "event_type": "summary_change",
                            "redirect": cached_result.is_redirect,
                            "creator": snapshot.creator,
                            "creation_time": snapshot.creation_time,
                            "levels": levels,
                        }
                        if levels is not None:
                            values.update(levels)
                        for field in change_fields:
                            if field not in values:
                                values[field] = getattr(cached_result, field, None)
                        current_seen = tuple(values[field] for field in change_fields)
                    else:
                        current_seen = app_module._badge_state_snapshot(
                            cached_result,
                            levels=levels,
                            content_stale=snapshot.content_stale,
                            creator=snapshot.creator,
                            creation_time=snapshot.creation_time,
                        )
                    if previous == current_seen:
                        continue

                    if compact:
                        payload = {
                            "qid": qid,
                            "overall": overall,
                            "content_stale": snapshot.content_stale,
                            "content_last_revid": cached_result.content_last_revid,
                        }
                    else:
                        payload = app_module._badge_payload(
                            qid,
                            cached_result,
                            levels=levels,
                            overall=overall,
                            content_stale=snapshot.content_stale,
                            creator=snapshot.creator,
                            creation_time=snapshot.creation_time,
                        )
                        payload["event_type"] = "summary_change"
                        payload["is_redirect"] = cached_result.is_redirect
                    # A revision can make UNKNOWN meaningful even when omitted on the wire.
                    if app_module._badge_payload_has_meaningful_state(payload):
                        last_seen[qid] = current_seen
                        if change_fields:
                            changed_fields = app_module._pubsub_changed_fields(previous, payload, change_fields)
                        else:
                            changed_fields = app_module._badge_state_changed_fields(previous, current_seen)
                        if wanted_fields is not None:
                            payload = app_module._filter_pubsub_payload(payload, wanted_fields)
                        payload["event"] = "summary_change"
                        payload["event_id"] = app_module._payload_signature(payload)
                        emitted = True
                        try:
                            await app_module._record_badge_served(
                                qid=qid,
                                payload=payload,
                                stream_name="pubsub_session",
                                batch_id=trace_batch_id,
                                changed_fields=changed_fields,
                            )
                        except Exception as exc:  # noqa: BLE001
                            print(f"PubSub badge SSE trace emit failed for {qid}: {exc}")
                        yield app_module._sse_message(payload)

                if batch_index < len(qid_batches) - 1:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    if await app_module._sleep_or_shutdown(
                        min(app_module._pubsub_event_batch_delay(poll_seconds), remaining)
                    ):
                        return

            if not emitted:
                yield app_module._sse_message({"event": "keepalive"})

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            wait_for_updates = getattr(session, "wait_for_updates", None)
            events_enabled = bool(getattr(session, "events_enabled", False))
            if callable(wait_for_updates) and events_enabled:
                now = time.monotonic()
                wait_seconds = min(
                    app_module.PUBSUB_KEEPALIVE_SECONDS,
                    max(0.0, next_reconcile - now),
                    remaining,
                )
                updates = await wait_for_updates(wait_seconds)
                if updates:
                    pending_qids = sorted(updates)
                    prefetched_snapshots = updates
                    continue
                if time.monotonic() >= next_reconcile:
                    pending_qids = qid_list
                    prefetched_snapshots = None
                    next_reconcile = (
                        time.monotonic() + app_module.PUBSUB_RECONCILE_SECONDS
                    )
                    continue
                pending_qids = []
                prefetched_snapshots = {}
                continue

            pending_qids = qid_list
            prefetched_snapshots = None
            if await app_module._sleep_or_shutdown(
                min(app_module._pubsub_event_batch_delay(poll_seconds), remaining)
            ):
                break

        if (
            time.monotonic() >= deadline
            and (app_module.SHUTDOWN_EVENT is None or not app_module.SHUTDOWN_EVENT.is_set())
            and not await request.is_disconnected()
        ):
            yield app_module._sse_message({"event": "stream_end"})
    finally:
        if session is not None:
            await session.close()
        await app_module._unregister_stream_task(stream_task)


@router.get("/api/pubsub/sessions/{owner_id}/{session_id}/events")
async def api_pubsub_session_events(
    owner_id: str,
    session_id: str,
    request: Request,
    after_event_id: int = Query(default=0, ge=0),
):
    owner = app_module._normalize_owner_id(owner_id)
    return StreamingResponse(
        _pubsub_event_stream(owner, session_id, request, after_event_id=after_event_id),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive"},
    )


@router.get("/creations", response_class=HTMLResponse)
async def ui_creations():
    return web_render_creations_dashboard_html()


@router.get("/creations/event", response_class=HTMLResponse)
async def ui_outreach_event():
    return render_outreach_event_html()


@router.get("/{filename}.md", include_in_schema=False)
async def static_markdown_page(filename: str):
    return _render_static_markdown_page(STATIC_DIR, f"{filename}.md")
