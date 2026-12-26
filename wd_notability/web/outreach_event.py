from __future__ import annotations

from fastapi.responses import HTMLResponse


def render_outreach_event_html() -> HTMLResponse:
    return HTMLResponse(
        """
<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>Outreach event report</title>
    <style>
      :root { color-scheme: light dark; --bg: #f5f1e8; --panel: #fffdf8; --text: #252525; --muted: #665f55; --border: #d8d0c2; --accent: #a34e25; --error: #a51d2d; }
      @media (prefers-color-scheme: dark) { :root { --bg: #171513; --panel: #211e1a; --text: #f3eee6; --muted: #bdb3a6; --border: #4b443b; --accent: #ef9b69; --error: #ff8f9c; } }
      body { margin: 0; background: var(--bg); color: var(--text); font: 16px/1.45 ui-sans-serif, system-ui, sans-serif; }
      header, main { max-width: 920px; margin: 0 auto; padding: 1.25rem 1.5rem; }
      header { padding-top: 2rem; }
      h1 { margin: 0 0 .35rem; }
      h2 { font-size: 1rem; margin: 0 0 .75rem; }
      .subtle, .hint { color: var(--muted); }
      .panel { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 1rem; margin-bottom: 1rem; }
      form { display: grid; gap: .75rem; }
      label { display: grid; gap: .3rem; }
      input { box-sizing: border-box; width: 100%; padding: .65rem .7rem; border: 1px solid var(--border); border-radius: 8px; background: var(--panel); color: var(--text); }
      button { padding: .65rem .85rem; border: 1px solid var(--accent); border-radius: 8px; background: var(--accent); color: #fff; cursor: pointer; font: inherit; }
      button:disabled { opacity: .6; cursor: wait; }
      .nav { display: flex; flex-wrap: wrap; gap: 1rem; margin-top: .75rem; }
      .user-list a { display: inline-flex; padding: 2px; }
      a { color: var(--accent); }
      .error { color: var(--error); font-weight: 700; }
      .event-meta { display: grid; gap: .35rem; margin-bottom: 1rem; }
      .user-list { display: grid; grid-template-columns: repeat(auto-fit, minmax(15rem, 1fr)); gap: .35rem .75rem; }
      .user-list > div { display: flex; align-items: center; justify-content: space-between; gap: .5rem; padding: .35rem; border-bottom: 1px solid var(--border); }
      .user-list label { overflow-wrap: anywhere; display: flex; flex-direction: row; align-items: center; gap: .45rem; }
      .user-list input { width: auto; }
      .hidden { display: none; }
    </style>
  </head>
  <body>
    <header>
      <h1>Outreach event report</h1>
      <p class="subtle">Resolve an Outreach Dashboard course, review its participants and facilitators, then open a creations report.</p>
      <nav class="nav"><a href="/creations">Creations</a><a href="/user">User report</a><a href="/">Item report</a></nav>
    </header>
    <main>
      <section class="panel">
        <form id="event-form">
          <label>Outreach Dashboard course URL
            <input id="event-url" name="url" type="text" required placeholder="Outreach URL or school/title" />
          </label>
          <button id="resolve-button" type="submit">Resolve event</button>
        </form>
        <p id="status" class="hint" aria-live="polite"></p>
        <p id="source-link" class="hint hidden"></p>
      </section>
      <section id="event-panel" class="panel hidden">
        <div id="event-meta" class="event-meta"></div>
        <h2>Editors</h2>
        <p class="hint">Participants and facilitators are selected by default. Select the chart icon beside an editor to see their EMPTY and NONE items for the event dates. Choose All dates in the report to see their full history.</p>
        <div id="user-list" class="user-list"></div>
        <p><button id="report-button" type="button">Open creations report</button></p>
      </section>
    </main>
    <script src="/static/outreach-event.js"></script>
  </body>
</html>
        """
    )
