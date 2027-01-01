from pathlib import Path

from wd_notability.web.creations import render_creations_dashboard_html


def test_creations_dashboard_bars_are_forced_left_to_right():
    html = render_creations_dashboard_html().body.decode("utf-8")

    assert ".bar {" in html
    assert "flex-direction: row;" in html
    assert "direction: ltr;" in html
    assert "Quality (low to high)" in html
    assert "id=\"connection-status\"" in html
    assert "Offline" in html
    assert "bucket-partial-weak" in html
    assert "repeating-linear-gradient(\n          135deg" in html
    assert 'href="/creations/event"' in html


def test_creations_dashboard_updates_streamed_evaluations_incrementally():
    script = Path("server/static/creations.js").read_text(encoding="utf-8")

    assert "const EVALUATION_COALESCE_INTERVAL_MS = 100;" in script
    assert "populationByQid: new Map()" in script
    assert "dirtyGroups: new Set(groups.keys())" in script
    assert "pendingEvaluations.set(payload.qid, payload);" in script
    assert "window.setTimeout(\n      flushPendingEvaluations,\n      EVALUATION_COALESCE_INTERVAL_MS," in script
    assert "for (const [qid, payload] of pendingEvaluations)" in script
    assert "applyEvaluation(qid, payload);" in script
    assert "pendingEvaluations.clear();\n    scheduleDashboardPaint();" in script
    assert "window.requestAnimationFrame(paintDashboard);" in script
    assert "for (const key of dashboard.dirtyGroups)" in script
    assert 'dashboard.sortMode === "strong_rate_asc"' in script
    apply_function = script.split("function applyEvaluation", 1)[1].split("function flushPendingEvaluations", 1)[0]
    assert "for (const item of state.population)" not in apply_function
    assert "collectDashboardData" not in apply_function
    assert "rebuildDashboard" not in apply_function
    assert 'if (data.event === "stream_end") {\n        if (generation !== state.loadGeneration) return;\n        flushPendingEvaluations();' in script
    assert "queueEvaluation(data);" in script


def test_creations_dashboard_uses_server_overall_bucket_without_deduction():
    script = Path("server/static/creations.js").read_text(encoding="utf-8")

    bucket_function = script.split("function bucketOf", 1)[1].split("function bucketClass", 1)[0]
    assert 'return normalizeBucket(fieldValue(item, evaluation, "overall"));' in bucket_function
    assert "has_sitelinks_count" not in bucket_function
    assert "has_claims_count" not in bucket_function
    assert "is_deleted" not in bucket_function
    assert '"redirect"' not in bucket_function
