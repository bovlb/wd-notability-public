from __future__ import annotations

import json
from urllib.parse import urlencode

from fastapi import APIRouter, Query
from fastapi.responses import HTMLResponse

from wd_notability.web.navigation import site_navigation

import server.app as app_module

router = APIRouter()


def _report_problem_url(qid: str) -> str:
    return (
        "https://www.wikidata.org/w/index.php?"
        + urlencode(
            {
                "title": "User_talk:Bovlb/wd-notability",
                "action": "edit",
                "section": "new",
                "dtpreload": "1",
                "preloadtitle": f"Problem with {qid}",
                "preload": "User:Bovlb/wd-notability/report-preload",
            }
        )
    )


@router.get("/admin/cache", response_class=HTMLResponse)
async def ui_admin_cache(qid: str = Query(default="")):
    error: str | None = None
    qid = qid.strip().upper()
    if qid and not app_module._is_valid_qid(qid):
        error = "400: qid must look like Q42"

    escaped_qid = app_module.escape(qid)
    qid_hint = "Q42" if not qid else qid
    initial_status = "Enter a QID to clear its caches."
    if error:
        initial_status = error

    return HTMLResponse(
        content=f"""
<!doctype html>
<html lang=\"en\">
  <head>
    <meta charset=\"utf-8\" />
    <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\" />
    <link rel=\"icon\" href=\"/static/favicon.svg\" type=\"image/svg+xml\" />
    <link rel=\"shortcut icon\" href=\"/favicon.ico\" />
    <title>wd_notability cache admin</title>
    <style>
      :root {{
        color-scheme: light dark;
        --bg: #f7f4ee;
        --panel: #fffaf1;
        --panel-strong: #fff2d9;
        --text: #16120d;
        --muted: #6c6256;
        --border: #d6c8b5;
        --link: #864d12;
        --warning: #8c3d00;
        --danger: #9f1d10;
        --success: #22663a;
      }}
      @media (prefers-color-scheme: dark) {{
        :root {{
          --bg: #16120d;
          --panel: #1f1913;
          --panel-strong: #2a2118;
          --text: #f4ebe0;
          --muted: #c5b8a7;
          --border: #4b3d2d;
          --link: #f2b15f;
          --warning: #ffb36b;
          --danger: #ff8d7a;
          --success: #8dd3a4;
        }}
      }}
      body {{
        margin: 0;
        font-family: ui-sans-serif, system-ui, sans-serif;
        background:
          radial-gradient(circle at top right, rgba(242, 177, 95, 0.12), transparent 34%),
          linear-gradient(180deg, var(--bg), color-mix(in srgb, var(--bg) 88%, #000 12%));
        color: var(--text);
      }}
      main {{
        max-width: 54rem;
        margin: 0 auto;
        padding: 2rem 1.25rem 3rem;
      }}
      .shell {{
        background: var(--panel);
        border: 1px solid var(--border);
        border-radius: 18px;
        box-shadow: 0 16px 44px rgba(0, 0, 0, 0.12);
        padding: 1.25rem;
      }}
      h1 {{
        margin: 0 0 .5rem;
        font-size: clamp(1.7rem, 4vw, 2.5rem);
      }}
      p {{
        line-height: 1.5;
      }}
      a {{
        color: var(--link);
      }}
      .status {{
        margin: 1rem 0 0;
        padding: .75rem .85rem;
        border: 1px solid var(--border);
        border-radius: 12px;
        background: var(--panel-strong);
      }}
      .error {{
        color: var(--danger);
        font-weight: 700;
      }}
      .warning {{
        color: var(--warning);
        font-weight: 700;
      }}
      .success {{
        color: var(--success);
        font-weight: 700;
      }}
      .controls {{
        display: flex;
        gap: .75rem;
        flex-wrap: wrap;
        align-items: end;
        margin: 1rem 0 0;
      }}
      label {{
        display: flex;
        flex-direction: column;
        gap: .35rem;
        font-weight: 700;
      }}
      input[type=text] {{
        min-width: 16rem;
        padding: .55rem .65rem;
        border-radius: 10px;
        border: 1px solid var(--border);
        background: var(--bg);
        color: var(--text);
      }}
      button {{
        padding: .55rem .8rem;
        border-radius: 10px;
        border: 1px solid var(--border);
        background: var(--panel-strong);
        color: var(--text);
        cursor: pointer;
      }}
      button[data-kind="content"] {{
        border-color: color-mix(in srgb, var(--danger) 50%, var(--border));
      }}
      pre {{
        margin: 0;
        white-space: pre-wrap;
        word-break: break-word;
      }}
    </style>
  </head>
  <body>
    <main>
      <div class=\"shell\">
        {site_navigation()}
        <h1>Cache admin</h1>
        <p>Clear the cached inlinks or content row for a specific item. This removes the stored result, not the item itself.</p>
        <p class=\"warning\">Use this only when you want the system to stop serving a cached result for one QID.</p>
        {f'<p class="status error">{app_module.escape(error)}</p>' if error else ''}
        <div class=\"controls\">
          <label>QID
            <input id=\"cache-qid\" type=\"text\" value=\"{escaped_qid}\" placeholder=\"{qid_hint}\" autocomplete=\"off\" />
          </label>
          <button id=\"clear-inlinks-button\" type=\"button\" data-kind=\"inlinks\">Clear inlinks cache</button>
          <button id=\"clear-content-button\" type=\"button\" data-kind=\"content\">Clear content cache</button>
        </div>
        <p id=\"cache-status\" class=\"status\">{app_module.escape(initial_status)}</p>
        <pre id=\"cache-output\"></pre>
      </div>
    </main>
    <script>
      const qidInput = document.getElementById("cache-qid");
      const status = document.getElementById("cache-status");
      const output = document.getElementById("cache-output");

      function normalizeQid(value) {{
        const qid = String(value || "").trim().toUpperCase();
        return /^Q[1-9]\\d*$/.test(qid) ? qid : "";
      }}

      async function clearCache(kind) {{
        const qid = normalizeQid(qidInput.value);
        if (!qid) {{
          status.textContent = "qid must look like Q42";
          status.className = "status error";
          output.textContent = "";
          return;
        }}

        status.textContent = `Clearing ${{kind}} cache for ${{qid}}...`;
        status.className = "status";
        output.textContent = "";

        const response = await fetch(`/api/admin/items/${{encodeURIComponent(qid)}}/${{kind}}-cache`, {{
          method: "DELETE",
          headers: {{
            "Accept": "application/json",
          }},
        }});
        const payload = await response.json().catch(() => ({{}}));
        if (!response.ok) {{
          throw new Error(payload.detail || `Request failed: ${{response.status}}`);
        }}

        status.textContent = `${{kind}} cache cleared for ${{payload.qid}}.`;
        status.className = "status success";
        output.textContent = JSON.stringify(payload, null, 2);
      }}

      document.getElementById("clear-inlinks-button").addEventListener("click", async () => {{
        try {{
          await clearCache("inlinks");
        }} catch (error) {{
          status.textContent = error instanceof Error ? error.message : "Clear failed.";
          status.className = "status error";
        }}
      }});

      document.getElementById("clear-content-button").addEventListener("click", async () => {{
        try {{
          await clearCache("content");
        }} catch (error) {{
          status.textContent = error instanceof Error ? error.message : "Clear failed.";
          status.className = "status error";
        }}
      }});
    </script>
  </body>
</html>
""")


@router.get("/", response_class=HTMLResponse)
async def ui_home(qid: str = Query(default="")):
    error: str | None = None
    should_load = False

    qid = qid.strip().upper()
    if qid and app_module._is_valid_qid(qid):
        should_load = True
    elif qid:
        error = "400: qid must look like Q42"

    escaped_qid = app_module.escape(qid)
    cache_badge_html = app_module._render_report_badge(None, qid, "cache")
    live_badge_html = app_module._render_report_badge(None, qid, "live")
    item_link_html = app_module._item_link_html(qid) if should_load else ""
    api_link_html = f"/api/items/{escaped_qid}/signals" if should_load else ""
    trace_link_html = f"/item-trace?qid={escaped_qid}" if should_load and app_module.ITEM_TRACE_ENABLED else ""
    admin_link_html = "/admin/cache"
    report_problem_url = _report_problem_url(qid) if should_load else ""
    report_html = "<p class='status' id='evaluation-status'>Enter a QID to evaluate an item.</p>"

    if error:
        report_html = f"<p class='error'>{app_module.escape(error)}</p>"
    elif should_load:
        report_html = (
            "<section class='result-panel' aria-live='polite'>"
            "<p class='status' id='evaluation-status'>Evaluating...</p>"
            "<section id='report-output'></section>"
            "</section>"
        )

    return HTMLResponse(
        content=f"""
<!doctype html>
<html lang=\"en\">
  <head>
    <meta charset=\"utf-8\" />
    <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\" />
    <link rel=\"icon\" href=\"/static/favicon.svg\" type=\"image/svg+xml\" />
    <link rel=\"icon\" href=\"/static/favicon-32.png\" type=\"image/png\" sizes=\"32x32\" />
    <link rel=\"icon\" href=\"/static/favicon-16.png\" type=\"image/png\" sizes=\"16x16\" />
    <link rel=\"shortcut icon\" href=\"/favicon.ico\" />
    <title>wd_notability signal report</title>
    <style>
      :root {{
        color-scheme: light dark;
        --bg: #fff;
        --text: #111;
        --border: #ddd;
        --muted-border: #eee;
        --header-bg: #f6f6f6;
        --nested-header-bg: #fbfbfb;
        --control-bg: #fff;
        --control-text: #111;
        --link: #0645ad;
        --error: #a10000;
        --level-none: #b00020;
        --level-weak: #b26a00;
        --level-strong: #1b7f2a;
        --level-partial-label: #b04d1a;
        --level-partial-weak-second: #c05d00;
        --level-partial-strong-second: #1b7f2a;
      }}
      @media (prefers-color-scheme: dark) {{
        :root {{
          --bg: #111418;
          --text: #e8eaed;
          --border: #3a3f46;
          --muted-border: #2e333a;
          --header-bg: #20252c;
          --nested-header-bg: #1a1f25;
          --control-bg: #171b21;
          --control-text: #e8eaed;
          --link: #8ab4f8;
          --error: #ff8a80;
          --level-none: #ff3b30;
          --level-weak: #ffd166;
          --level-strong: #81c995;
          --level-partial-label: #ff8c68;
          --level-partial-weak-second: #ffb566;
          --level-partial-strong-second: #8bd98f;
        }}
      }}
      body {{ font-family: ui-sans-serif, system-ui, sans-serif; margin: 2rem; background: var(--bg); color: var(--text); }}
      a {{ color: var(--link); }}
      .report-header {{ display: flex; justify-content: space-between; align-items: flex-start; gap: 1.5rem; margin-bottom: .25rem; }}
      .report-title {{ min-width: 0; display: flex; flex-direction: column; gap: .35rem; }}
      .report-header h1 {{ margin: 0; }}
      .report-badge-grid {{ display: grid; gap: 1rem; grid-template-columns: repeat(2, minmax(12rem, 1fr)); align-items: start; }}
      .report-badge-card {{ display: flex; flex-direction: column; align-items: center; gap: .5rem; padding: .75rem; border: 1px solid var(--border); border-radius: 12px; background: var(--panel, transparent); }}
      .report-badge-card h2 {{ margin: 0; font-size: 1rem; }}
      .report-badge-link {{ display: inline-flex; flex: 0 0 auto; border-radius: 6px; position: relative; overflow: visible; }}
      .report-badge-link:focus-visible {{ outline: 2px solid var(--link); outline-offset: 4px; }}
      .report-badge {{ width: 9.5rem; height: 9.5rem; flex: 0 0 auto; }}
      .notability-badge-hovercard {{
        position: absolute;
        left: 50%;
        top: calc(100% + 8px);
        transform: translateX(-50%) translateY(4px);
        min-width: 17rem;
        max-width: min(22rem, 90vw);
        padding: .6rem .7rem;
        border: 1px solid var(--border);
        border-radius: 12px;
        background: var(--bg);
        color: var(--text);
        box-shadow: 0 12px 30px rgba(0, 0, 0, .22);
        opacity: 0;
        visibility: hidden;
        pointer-events: none;
        transition: opacity .12s ease, transform .12s ease, visibility .12s ease;
        z-index: 20;
      }}
      .report-badge-link:hover .notability-badge-hovercard,
      .report-badge-link:focus-visible .notability-badge-hovercard,
      .report-badge-link:focus-within .notability-badge-hovercard {{
        opacity: 1;
        visibility: visible;
        transform: translateX(-50%) translateY(0);
      }}
      .notability-badge-hovercard-body {{
        display: flex;
        flex-direction: column;
        gap: .14rem;
      }}
      .notability-badge-hovercard-row {{
        display: flex;
        align-items: baseline;
        justify-content: space-between;
        gap: .75rem;
        padding-left: calc(var(--badge-hovercard-depth, 0) * .85rem);
        line-height: 1.1;
      }}
      .notability-badge-hovercard-label {{
        font-size: .84rem;
        font-weight: 600;
        display: flex;
        flex-direction: column;
        align-items: flex-start;
        gap: .08rem;
      }}
      .notability-badge-hovercard-label-title {{ line-height: 1.05; }}
      .notability-badge-hovercard-label-subtitle {{
        font-size: .66rem;
        font-weight: 700;
        letter-spacing: .08em;
        line-height: 1;
        text-transform: uppercase;
        color: var(--muted, #666);
      }}
      .notability-badge-hovercard-value {{
        font-size: .84rem;
        font-weight: 700;
        text-align: right;
        white-space: nowrap;
      }}
      .notability-badge-hovercard-value.level-none {{ color: var(--level-none); }}
      .notability-badge-hovercard-value.level-weak {{ color: var(--level-weak); }}
      .notability-badge-hovercard-value.level-strong {{ color: var(--level-strong); }}
      .notability-badge-hovercard-value.level-not-at-risk {{ color: #36c; }}
      .notability-badge-hovercard-value.level-unknown {{ color: var(--muted, #666); }}
      .notability-badge-hovercard-value .level-partial-prefix,
      .level-partial-prefix {{ color: var(--level-none); font-weight: 700; }}
      .notability-badge-hovercard-value .level-partial-weak .level-weak,
      .level-partial-weak .level-weak {{ color: var(--level-weak); }}
      .notability-badge-hovercard-value .level-partial-strong .level-strong,
      .level-partial-strong .level-strong {{ color: var(--level-strong); }}
      .report-form {{ display: flex; gap: .75rem; align-items: center; flex-wrap: wrap; margin: 0; }}
      input[type=text] {{ padding: .5rem .6rem; min-width: 14rem; background: var(--control-bg); color: var(--control-text); border: 1px solid var(--border); }}
      button {{ padding: .5rem .8rem; background: var(--control-bg); color: var(--control-text); border: 1px solid var(--border); }}
      .status {{ color: var(--text); }}
      .comparison-grid {{ display: grid; gap: 1rem; grid-template-columns: repeat(auto-fit, minmax(24rem, 1fr)); margin-bottom: 1rem; }}
      .comparison-card {{ border: 1px solid var(--border); border-radius: 12px; padding: 1rem; background: var(--panel, transparent); }}
      .comparison-card h2 {{ margin-top: 0; }}
      .criterion-section {{ display: block; margin: 0 0 1rem; padding: .75rem; border: 1px solid var(--border); border-radius: 10px; background: var(--panel, transparent); }}
      .criterion-section > summary {{ cursor: pointer; font-weight: 700; }}
      .criterion-section[open] > summary {{ margin-bottom: .75rem; }}
      .comparison-table, .levels-table, .queue-table {{ border-collapse: collapse; width: 100%; margin-bottom: 1rem; table-layout: fixed; }}
      .comparison-table th, .comparison-table td, .levels-table th, .levels-table td, .queue-table th, .queue-table td {{ border: 1px solid var(--border); padding: .4rem .5rem; text-align: left; vertical-align: top; }}
      .comparison-table th, .levels-table th, .queue-table th {{ background: var(--header-bg); }}
      .comparison-table .status-cell {{ width: 2rem; text-align: center; font-weight: 700; }}
      .comparison-table .diff td {{ background: rgba(161, 0, 0, 0.06); }}
      .comparison-table .same .status-cell {{ color: transparent; }}
      .inlinks-report {{ display: block; margin: 0 0 1rem; padding: .75rem; border: 1px solid var(--border); border-radius: 10px; background: var(--panel, transparent); }}
      .inlinks-report > summary {{ cursor: pointer; font-weight: 700; }}
      .inlinks-report[open] > summary {{ margin-bottom: .75rem; }}
      .subtle {{ color: var(--muted, #666); margin: 0 0 .75rem; }}
      pre {{ margin: 0; white-space: pre-wrap; word-break: break-word; }}
    .props-table {{ margin: 0; width: 100%; table-layout: fixed; }}
    .props-table th, .props-table td {{ border: 1px solid var(--muted-border); padding: .3rem .4rem; font-size: 0.92em; vertical-align: top; }}
    .props-table th:first-child, .props-table td:first-child {{ width: 10rem; }}
      .props-table td {{ overflow-wrap: anywhere; word-break: break-word; }}
      .props-table a {{ overflow-wrap: anywhere; word-break: break-word; }}
      .props-table th {{ background: var(--nested-header-bg); }}
      .error {{ color: var(--error); font-weight: 600; }}
      .links {{ display: flex; gap: .75rem; align-items: center; margin: 0; flex-wrap: wrap; }}
      .links button {{
        border: 1px solid var(--border);
        border-radius: 10px;
        padding: .45rem .7rem;
        background: linear-gradient(180deg, var(--panel-strong), var(--panel));
        color: var(--text);
        cursor: pointer;
      }}
            .level-none {{ color: var(--level-none); font-weight: 600; }}
            .level-unknown {{ color: var(--muted, #666); font-weight: 600; }}
            .level-weak {{ color: var(--level-weak); font-weight: 600; }}
            .level-strong {{ color: var(--level-strong); font-weight: 700; }}
            .level-partial-weak,
            .level-partial-strong {{ font-weight: 700; }}
            .level-partial-prefix {{ color: var(--level-none); font-weight: 700; }}
            .level-partial-weak .level-weak {{ color: var(--level-weak); }}
            .level-partial-strong .level-strong {{ color: var(--level-strong); }}
    </style>
  </head>
  <body>
    {site_navigation("/")}
    <div class=\"report-header\">
      <div class=\"report-title\">
        <h1>Wikidata Notability Signal Report</h1>
        {f'<div class="item-link">Item: {item_link_html}</div>' if item_link_html else ''}
        <form class=\"report-form\" method=\"get\" action=\"/\">
          <label>QID <input type=\"text\" name=\"qid\" value=\"{escaped_qid}\" placeholder=\"Q42\" /></label>
          <button type=\"submit\">Evaluate</button>
        </form>
        <div class=\"links\">
          <a href=\"{admin_link_html}\">Admin cache</a>
          {f'<a href="{api_link_html}">API</a>' if api_link_html else ''}
          {f'<a href="{trace_link_html}">Trace</a>' if trace_link_html else ''}
          {f'<a id="report-problem-link" href="{report_problem_url}" target="_blank" rel="noopener noreferrer">Report a problem</a>' if report_problem_url else ''}
          {f'<button id="copy-report-details-button" type="button">Copy details to clipboard</button>' if report_problem_url else ''}
        </div>
      </div>
      <div class=\"report-badge-grid\" aria-label=\"Cache and live report badges\">
        <section class=\"report-badge-card\" data-badge-role=\"cache\">
          <h2>Cache</h2>
          <a class=\"report-badge-link\" href=\"/badge.md\" aria-label=\"Open badge help\">
            {cache_badge_html}
          </a>
        </section>
        <section class=\"report-badge-card\" data-badge-role=\"live\">
          <h2>Live</h2>
          <a class=\"report-badge-link\" href=\"/badge.md\" aria-label=\"Open badge help\">
            {live_badge_html}
          </a>
        </section>
      </div>
    </div>
    {report_html}
    <script>
      const evaluationQid = {json.dumps(qid if should_load else "")};
      const reportProblemBaseUrl = "https://www.wikidata.org/w/index.php";
      const reportProblemTitle = "User_talk:Bovlb/wd-notability";
      function badgeLevel(data, field, levelKey) {{
        if (field === "n" && data?.levels?.N === "unknown" &&
            ["N1", "N2", "N2a", "N2b", "N3", "N3_inlinks", "N3_osm", "N3_wikisub", "N3_sdc"].some(
              key => ["weak", "strong", "partial-weak", "partial-strong"].includes(data.levels[key])
            )) return "NOT-AT-RISK";
        if (data && Object.prototype.hasOwnProperty.call(data, field)) {{
          return String(data[field] == null ? "unknown" : data[field]).toUpperCase();
        }}
        if (data && levelKey && Object.prototype.hasOwnProperty.call(data, levelKey)) {{
          return String(data[levelKey] == null ? "unknown" : data[levelKey]).toUpperCase();
        }}
        if (data && data.levels && levelKey && Object.prototype.hasOwnProperty.call(data.levels, levelKey)) {{
          return String(data.levels[levelKey] == null ? "unknown" : data.levels[levelKey]).toUpperCase();
        }}
        return "UNKNOWN";
      }}
      function badgeTooltipText(value) {{
        const text = String(value == null ? "unknown" : value).toUpperCase();
        return text === "UNKNOWN" ? "UNKNOWN / PENDING" : text;
      }}
      function boolText(value) {{
        if (value === true) return "YES";
        if (value === false) return "NO";
        return "UNKNOWN";
      }}
      function levelClassName(value) {{
        const text = String(value == null ? "unknown" : value).toLowerCase();
        if (text === "not-at-risk") return "level-not-at-risk";
        if (text === "none") return "level-none";
        if (text === "weak") return "level-weak";
        if (text === "strong") return "level-strong";
        if (text === "partial-weak") return "level-partial-weak";
        if (text === "partial-strong") return "level-partial-strong";
        return "level-unknown";
      }}
      function escapeHtml(value) {{
        return String(value).replace(/[&<>"']/g, (ch) => ({{
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;",
        }})[ch]);
      }}
      function formatCreationTime(value) {{
        if (!value) return "";
        if (typeof value === "number" && Number.isFinite(value)) {{
          const d = new Date(value < 1e12 ? value * 1000 : value);
          return Number.isFinite(d.getTime()) ? d.toISOString().replace(/\\.\\d{{3}}Z$/, "Z") : String(value);
        }}
        const text = String(value).trim();
        if (/^\\d+$/.test(text)) {{
          const numeric = Number(text);
          if (Number.isFinite(numeric)) {{
            const d = new Date(text.length <= 10 ? numeric * 1000 : numeric);
            if (Number.isFinite(d.getTime())) {{
              return d.toISOString().replace(/\\.\\d{{3}}Z$/, "Z");
            }}
          }}
        }}
        const match = text.match(/^(\\d{{4}})(\\d{{2}})(\\d{{2}})(\\d{{2}})(\\d{{2}})(\\d{{2}})$/);
        if (!match) return text;
        return `${{match[1]}}-${{match[2]}}-${{match[3]}} ${{match[4]}}:${{match[5]}}:${{match[6]}} UTC`;
      }}
      function buildBadgeTooltip(report) {{
        const snapshot = report && report.cached_snapshot && typeof report.cached_snapshot === "object"
          ? report.cached_snapshot
          : report || {{}};
        const lines = [
          `Overall: ${{badgeTooltipText(badgeLevel(report, "n", "N"))}}`,
          `N12 intrinsic: ${{badgeTooltipText(badgeLevel(report, "N12", "N12"))}}`,
          `N1 sitelinks: ${{badgeTooltipText(badgeLevel(report, "n1", "N1"))}}`,
          `N2: ${{badgeTooltipText(badgeLevel(report, "N2", "N2"))}}`,
          `N2a identifiers: ${{badgeTooltipText(badgeLevel(report, "n2a", "N2a"))}}`,
          `N2b sources: ${{badgeTooltipText(badgeLevel(report, "n2b", "N2b"))}}`,
          `Sitelinks count: ${{report.has_sitelinks_count ?? "UNKNOWN"}}`,
          `Claims count: ${{report.has_claims_count ?? "UNKNOWN"}}`,
          `Content stale: ${{boolText(snapshot.content_stale ?? report.content_stale)}}`,
          `N3 extrinsic: ${{badgeTooltipText(badgeLevel(report, "n3", "N3"))}}`,
          `N3_inlinks: ${{badgeTooltipText(badgeLevel(report, "n3_inlinks", "N3_inlinks"))}}`,
          `Inlinks count: ${{report.inlinks_count ?? "UNKNOWN"}}`,
          `N3_osm: ${{badgeTooltipText(badgeLevel(report, "n3_osm", "N3_osm"))}}`,
          `N3_sdc: ${{badgeTooltipText(badgeLevel(report, "n3_sdc", "N3_sdc"))}}`,
          `N3_wikisub: ${{badgeTooltipText(badgeLevel(report, "n3_wikisub", "N3_wikisub"))}}`,
        ];
        if (report.is_deleted === true) {{
          lines.push("Deleted: YES");
        }}
        if (report.is_redirect === true) {{
          lines.push(`Redirect target: ${{report.redirect_target != null ? `Q${{report.redirect_target}}` : "UNKNOWN"}}`);
        }}
        if (snapshot.creator) {{
          lines.push(`Creator: ${{String(snapshot.creator)}}`);
        }}
        if (snapshot.creation_time) {{
          lines.push(`Created: ${{formatCreationTime(snapshot.creation_time)}}`);
        }}
        if (snapshot.last_updated) {{
          lines.push(`Last updated: ${{formatCreationTime(snapshot.last_updated)}}`);
        }}
        if (snapshot.inlinks_last_evaluated) {{
          lines.push(`Modified: ${{formatCreationTime(snapshot.inlinks_last_evaluated)}}`);
        }}
        return lines.join("\\n");
      }}
      function buildBadgeHovercardRow(label, value, depth = 0, subtitle = null, valueClass = "") {{
        const labelHtml = subtitle
          ? `<span class="notability-badge-hovercard-label"><span class="notability-badge-hovercard-label-title">${{escapeHtml(label)}}</span><span class="notability-badge-hovercard-label-subtitle">${{escapeHtml(subtitle)}}</span></span>`
          : `<span class="notability-badge-hovercard-label">${{escapeHtml(label)}}</span>`;
        const classes = ["notability-badge-hovercard-row"];
        if (valueClass) {{
          classes.push(valueClass);
        }}
        const valueText = value == null ? "UNKNOWN" : String(value);
        return `<div class="${{classes.join(" ")}}" style="--badge-hovercard-depth: ${{depth}}">${{labelHtml}}<span class="notability-badge-hovercard-value ${{escapeHtml(valueClass)}}">${{escapeHtml(valueText)}}</span></div>`;
      }}
      function buildBadgeHovercard(report) {{
        const snapshot = report && report.cached_snapshot && typeof report.cached_snapshot === "object"
          ? report.cached_snapshot
          : report || {{}};
        const rows = [
          buildBadgeHovercardRow("Overall", badgeTooltipText(badgeLevel(report, "n", "N")), 0, null, levelClassName(badgeLevel(report, "n", "N"))),
          buildBadgeHovercardRow("N12 intrinsic", badgeTooltipText(badgeLevel(report, "N12", "N12")), 1, null, levelClassName(badgeLevel(report, "N12", "N12"))),
          buildBadgeHovercardRow("N1 sitelinks", badgeTooltipText(badgeLevel(report, "n1", "N1")), 2, null, levelClassName(badgeLevel(report, "n1", "N1"))),
          buildBadgeHovercardRow("Sitelinks count", report.has_sitelinks_count ?? "UNKNOWN", 3),
          buildBadgeHovercardRow("N2", badgeTooltipText(badgeLevel(report, "N2", "N2")), 2, null, levelClassName(badgeLevel(report, "N2", "N2"))),
          buildBadgeHovercardRow("N2a identifiers", badgeTooltipText(badgeLevel(report, "n2a", "N2a")), 3, null, levelClassName(badgeLevel(report, "n2a", "N2a"))),
          buildBadgeHovercardRow("N2b sources", badgeTooltipText(badgeLevel(report, "n2b", "N2b")), 3, null, levelClassName(badgeLevel(report, "n2b", "N2b"))),
          buildBadgeHovercardRow("Claims count", report.has_claims_count ?? "UNKNOWN", 3),
          buildBadgeHovercardRow("Content stale", boolText(snapshot.content_stale ?? report.content_stale), 2),
        ];
        if (report.is_deleted === true) {{
          rows.push(buildBadgeHovercardRow("Deleted", "YES", 2));
        }}
        if (report.is_redirect === true) {{
          rows.push(buildBadgeHovercardRow("Redirect target", report.redirect_target != null ? `Q${{report.redirect_target}}` : "UNKNOWN", 2));
        }}
        rows.push(
          buildBadgeHovercardRow("N3 extrinsic", badgeTooltipText(badgeLevel(report, "n3", "N3")), 1, null, levelClassName(badgeLevel(report, "n3", "N3"))),
          buildBadgeHovercardRow("N3_inlinks", badgeTooltipText(badgeLevel(report, "n3_inlinks", "N3_inlinks")), 2, null, levelClassName(badgeLevel(report, "n3_inlinks", "N3_inlinks"))),
          buildBadgeHovercardRow("Inlinks count", report.inlinks_count ?? "UNKNOWN", 3),
          buildBadgeHovercardRow("N3_osm", badgeTooltipText(badgeLevel(report, "n3_osm", "N3_osm")), 2, null, levelClassName(badgeLevel(report, "n3_osm", "N3_osm"))),
          buildBadgeHovercardRow("N3_sdc", badgeTooltipText(badgeLevel(report, "n3_sdc", "N3_sdc")), 2, null, levelClassName(badgeLevel(report, "n3_sdc", "N3_sdc"))),
          buildBadgeHovercardRow("N3_wikisub", badgeTooltipText(badgeLevel(report, "n3_wikisub", "N3_wikisub")), 2, null, levelClassName(badgeLevel(report, "n3_wikisub", "N3_wikisub"))),
        );
        return `<div class="notability-badge-hovercard-body">${{rows.join("")}}</div>`;
      }}
      function updateBadge(badge, report) {{
        if (!badge || !report) return;
        const svg = badge.querySelector(".report-badge");
        const levels = report.levels || {{}};
        const levelKeys = {{
          n: "N",
          n1: "N1",
          n2a: "N2a",
          n2b: "N2b",
          n3: "N3",
          n3_inlinks: "N3_inlinks",
          n3_osm: "N3_osm",
          n3_wikisub: "N3_wikisub",
          n3_sdc: "N3_sdc",
        }};
        const data = {{
          redirect: report.is_redirect,
          has_claims_count: report.has_claims_count,
          has_sitelinks_count: report.has_sitelinks_count,
          is_deleted: report.is_deleted,
          levels,
        }};
        if (svg) {{
          svg.setAttribute("data-deleted", report.is_deleted ? "true" : "false");
          svg.setAttribute("data-has-inlinks", Number(report.inlinks_count) > 0 ? "true" : "false");
        }}
        for (const field of ["n", "n1", "n2a", "n2b", "n3", "n3_inlinks", "n3_osm", "n3_wikisub", "n3_sdc", "redirect", "has_claims", "is_deleted"]) {{
          const elements = svg ? svg.querySelectorAll(`[data-field="${{field}}"]`) : [];
          if (!elements.length) continue;
          let value;
          if (field === "has_claims" && (badgeLevel(data, "n2a", "N2a") === "UNKNOWN" || badgeLevel(data, "n2b", "N2b") === "UNKNOWN")) {{
            value = "unknown";
          }} else if (field === "has_claims") {{
            const numeric = Number(data.has_claims_count);
            value = Number.isFinite(numeric) ? (numeric > 0 ? "true" : "false") : "unknown";
          }} else if (Object.prototype.hasOwnProperty.call(levelKeys, field)) {{
            value = field === "n" ? badgeLevel(report, field, "N").toLowerCase()
              : String(levels[levelKeys[field]] ?? "unknown");
          }} else {{
            value = data[field] == null ? "unknown" : String(data[field]);
          }}
          for (const el of elements) {{
            el.setAttribute("data-value", value);
          }}
        }}
        badge.setAttribute("aria-label", buildBadgeTooltip(report));
        const hovercard = badge.querySelector(".notability-badge-hovercard");
        if (hovercard) {{
          hovercard.innerHTML = buildBadgeHovercard(report);
        }}
      }}
      function renderBadgeFromReport(report) {{
        const cacheBadge = document.querySelector('[data-badge-role="cache"] .report-badge-link');
        const liveBadge = document.querySelector('[data-badge-role="live"] .report-badge-link');
        const cacheReport = report && report.cached_snapshot ? report.cached_snapshot : report;
        updateBadge(cacheBadge, cacheReport);
        updateBadge(liveBadge, report);
      }}
      function buildReportProblemTitle(report) {{
        const qid = String(report && report.qid ? report.qid : evaluationQid || "").trim().toUpperCase();
        return qid ? `Problem with ${{qid}}` : "Problem with wd-notability";
      }}
      function buildReportProblemSummary(report) {{
        const levels = report && report.levels ? report.levels : {{}};
        const parts = [
          `overall ${{String(levels.N ?? "unknown").toUpperCase()}}`,
          `N12 ${{String(levels.N12 ?? "unknown").toUpperCase()}}`,
          `N1 ${{String(levels.N1 ?? "unknown").toUpperCase()}}`,
          `N2 ${{String(levels.N2 ?? "unknown").toUpperCase()}}`,
          `N2a ${{String(levels.N2a ?? "unknown").toUpperCase()}}`,
          `N2b ${{String(levels.N2b ?? "unknown").toUpperCase()}}`,
          `N3 ${{String(levels.N3 ?? "unknown").toUpperCase()}}`,
          `N3_inlinks ${{String(levels.N3_inlinks ?? "unknown").toUpperCase()}}`,
          `N3_osm ${{String(levels.N3_osm ?? "unknown").toUpperCase()}}`,
          `N3_wikisub ${{String(levels.N3_wikisub ?? "unknown").toUpperCase()}}`,
          `N3_sdc ${{String(levels.N3_sdc ?? "unknown").toUpperCase()}}`,
        ];
        if (report && report.is_redirect) {{
          parts.push("redirect");
        }}
        if (report && report.is_deleted) {{
          parts.push("deleted");
        }}
        if (report && report.content_stale) {{
          parts.push("stale");
        }}
        return parts.join("; ");
      }}
      function buildReportProblemText(report) {{
        const qid = String(report && report.qid ? report.qid : evaluationQid || "").trim().toUpperCase();
        const reportUrl = window.location.href;
        const reportDate = new Date().toISOString();
        const summary = buildReportProblemSummary(report);
        return [
          `* Item: {{{{Q|${{qid || "UNKNOWN"}}}}}}`,
          `* URL: ${{reportUrl}}`,
          `* Date: ${{reportDate}}`,
          `* Summary: ${{summary || "UNKNOWN"}}`,
        ].join("\\n");
      }}
      function buildReportProblemPreloadParams(report) {{
        const qid = String(report && report.qid ? report.qid : evaluationQid || "").trim().toUpperCase();
        const reportUrl = window.location.href;
        const reportDate = new Date().toISOString();
        const summary = buildReportProblemSummary(report);
        return [qid, reportUrl, reportDate, summary];
      }}
      function updateReportProblemLink(report) {{
        const link = document.getElementById("report-problem-link");
        if (!link) return;
        const params = new URLSearchParams();
        params.set("title", reportProblemTitle);
        params.set("action", "edit");
        params.set("section", "new");
        params.set("dtpreload", "1");
        params.set("preloadtitle", buildReportProblemTitle(report));
        params.set("preload", "User:Bovlb/wd-notability/report-preload");
        for (const value of buildReportProblemPreloadParams(report)) {{
          params.append("preloadparams[]", value);
        }}
        link.href = `${{reportProblemBaseUrl}}?${{params.toString()}}`;
      }}
      async function copyReportProblemText(report) {{
        const text = buildReportProblemText(report);
        if (navigator.clipboard && navigator.clipboard.writeText) {{
          await navigator.clipboard.writeText(text);
          return;
        }}
        const textarea = document.createElement("textarea");
        textarea.value = text;
        textarea.style.position = "fixed";
        textarea.style.opacity = "0";
        document.body.appendChild(textarea);
        textarea.focus();
        textarea.select();
        document.execCommand("copy");
        textarea.remove();
      }}
      function bindReportProblemCopy(report) {{
        const button = document.getElementById("copy-report-details-button");
        if (!button) return;
        button.addEventListener("click", async () => {{
          const originalText = button.textContent;
          try {{
            await copyReportProblemText(report);
            button.textContent = "Copied";
            window.setTimeout(() => {{
              button.textContent = originalText;
            }}, 1500);
          }} catch (error) {{
            button.textContent = "Copy failed";
            window.setTimeout(() => {{
              button.textContent = originalText;
            }}, 1500);
          }}
        }});
      }}
      async function loadEvaluation() {{
        if (!evaluationQid) return;
        const status = document.getElementById("evaluation-status");
        const output = document.getElementById("report-output");
        try {{
          const response = await fetch(`/api/items/${{encodeURIComponent(evaluationQid)}}/signals`);
          if (!response.ok) {{
            throw new Error(`Request failed: ${{response.status}}`);
          }}
          const report = await response.json();
          renderBadgeFromReport(report);
          updateReportProblemLink(report);
          bindReportProblemCopy(report);
          if (status) status.textContent = "Evaluation complete.";
          if (output) output.innerHTML = report.html || "";
        }} catch (error) {{
          if (status) {{
            status.textContent = error instanceof Error ? error.message : "Evaluation failed.";
            status.classList.add("error");
          }}
        }}
      }}
      loadEvaluation();
    </script>
  </body>
</html>
""")
