const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const { runInNewContext } = require("node:vm");

const combinations = readFileSync(require.resolve("../server/static/report-combinations.js"), "utf8");
const script = combinations + readFileSync(require.resolve("../server/static/user-report.js"), "utf8");

function element() {
  return {
    rows: [], children: [], style: {},
    append(...children) { this.children.push(...children); },
    addEventListener() {},
    replaceChildren() { this.rows = []; this.children = []; },
    insertRow() { const row = element(); this.rows.push(row); return row; },
    insertCell() { const cell = element(); this.children.push(cell); return cell; },
  };
}

test("a missing creator shows guidance without polling or reporting zero creations", async () => {
  const controls = {};
  const timers = [];
  runInNewContext(script, {
    URLSearchParams, location: new URL("https://example.org/user?user=Mangilo"),
    ResizeObserver: class { disconnect() {} observe() {} }, navigator: { languages: ["en"] },
    history: { replaceState() {} }, window: { addEventListener() {} },
    document: { getElementById(key) { return controls[key] ??= element(); }, createElement: element },
    setTimeout(fn, ms) { timers.push(ms); }, clearTimeout() {},
    async fetch() {
      return Response.json({ detail: "Creator not found in the cache." }, { status: 404 });
    },
  });
  await new Promise(setImmediate);
  assert.equal(controls.status.textContent,
    "Mangilo · Creator not found in the cache. Check the username or try again later.");
  assert.equal(controls.results.hidden, true);
  assert.deepEqual(timers, []);
});

test("interest covers visible and hidden UNKNOWN items as live classifications change", async () => {
  const location = new URL("https://example.org/user?user=éXample&start=2024-01-01&end=2026-01-02");
  const controls = {};
  const listeners = {};
  const timers = new Map();
  const requests = [];
  const lookups = [];
  const badgeRequests = [];
  let firstRequest;
  let finishBadge;
  const languages = ["fr-CA", "en-GB"];
  let resize;
  let stream;
  let copied;
  const scans = [];
  const progress = [];
  const summaries = [];
  let now = Date.parse("2026-01-01T00:00:00Z");
  // Q3 (life), Q2 (Earth), Q1 (universe) are sample records.
  const pages = [
    { items: [
      { qid: "Q3", overall: "none", stale: true, created: now / 1000 - 95 },
    ], next: 3 },
    { items: [
      { qid: "Q2", overall: "unknown", created: now / 1000 - 30 },
    ], next: 2 },
    { items: [{ qid: "Q1", overall: "strong", created: now / 1000 - 550 * 86400 }], next: null },
  ];
  runInNewContext(script, {
    URLSearchParams, location,
    ResizeObserver: class {
      constructor(callback) { resize = callback; }
      observe() {}
      disconnect() {}
    },
    Date: class extends Date { static now() { return now; } },
    AbortSignal, navigator: { languages, clipboard: { async writeText(text) { copied = text; } } },
    history: { replaceState(_, title, href) { location.href = new URL(href, location).href; } },
    window: { addEventListener(name, fn) { listeners[name] = fn; } },
    document: { getElementById(id) { return controls[id] ??= element(); }, createElement: element },
    async fetch(url, options) {
      if (url.startsWith("https://www.wikidata.org/w/api.php?")) {
        lookups.push(Object.fromEntries(new URL(url).searchParams));
        if (lookups.length === 2) throw new Error("offline");
        return { ok: true, json: async () => ({ entities: {
          Q3: { // life
            labels: {
              fr: { language: "fr", value: "Univers" },
              en: { language: "en", value: "Universe" },
              mul: { language: "mul", value: "Default label" },
            },
            descriptions: { en: { language: "en", value: "All of space and time" } },
          },
        } }) };
      }
      if (url.startsWith("/api/user/badges?")) {
        badgeRequests.push(new URL(url, location).searchParams.get("qids"));
        if (badgeRequests.length === 1) await new Promise(resolve => { finishBadge = resolve; });
        return { ok: true, json: async () => ({ Q3: "<svg></svg>" }) };
      }
      if (url !== "/subscribe") {
        assert.equal(new URL(url, location).searchParams.get("user"), "ÉXample");
        assert.equal(new URL(url, location).searchParams.get("start"), "2024-01-01");
        assert.equal(new URL(url, location).searchParams.get("end"), "2026-01-02");
        if (scans.length === 1) firstRequest = timers.get(250)();
        progress.push(controls.status.textContent);
        summaries.push([
          controls.filters.children[3].textContent,
          controls["overview-bar"].hidden,
        ]);
        const params = new URL(url, location).searchParams;
        scans.push(params.get("after") + "/" + params.get("before"));
        const page = pages.shift();
        if (page instanceof Error) throw page;
        if (page instanceof Response) return page;
        assert.equal(new URL(url, location).searchParams.get("compact"), "1");
        return { ok: true, json: async () => ({
          rows: page.items.map(item => [item.qid, item.overall, item.created, item.stale]),
          next: page.next,
        }) };
      }
      requests.push(JSON.parse(options.body));
      return { ok: true, json: async () => ({ subscription_id: "report" }) };
    },
    EventSource: class {
      constructor(url) { stream = this; this.url = url; }
      close() { this.closed = true; }
    },
    setTimeout(fn, ms) { timers.set(ms, fn); return ms; },
    clearTimeout(ms) { timers.delete(ms); },
  });
  await new Promise(setImmediate);
  assert.deepEqual(summaries.slice(1), [
    ["NONE 1", true],
    ["NONE 1", true],
  ]);
  assert.equal(controls["overview-bar"].hidden, false);
  assert.deepEqual(progress.slice(1), [
    "ÉXample · Loading… 1 creation loaded so far",
    "ÉXample · Loading… 2 creations loaded so far",
  ]);
  assert.deepEqual(controls.filters.children.slice(0, 2).map(button => button.textContent),
    ["DELETED 0 (0%)", "REDIRECT 0 (0%)"]);
  const [removed, risk, problem] = controls.combinations.children;
  assert.equal(removed.children.at(-1).textContent, "REMOVED 0 · 0%");
  assert.equal(risk.children.at(-1).textContent, "AT-RISK 1 · 33.3%");
  assert.equal(problem.children.at(-1).textContent, "PROBLEM 1 · 33.3%");
  assert.equal(problem.children.length, 5);
  assert.equal(controls.user.value, "ÉXample");
  assert.equal(controls["instructor-report"].hidden, false);
  assert.equal(controls["instructor-report"].href, "/creations/instructor?user=%C3%89Xample");
  assert.equal(controls["user-talk"].hidden, false);
  assert.equal(controls["user-talk"].textContent, "User talk:ÉXample");
  const talkPage = new URL(controls["user-talk"].href);
  assert.equal(talkPage.origin, "https://www.wikidata.org");
  assert.equal(talkPage.searchParams.get("title"), "User talk:ÉXample");
  assert.equal(controls.contributions.hidden, false);
  const contributions = new URL(controls.contributions.href);
  assert.equal(contributions.origin, "https://www.wikidata.org");
  assert.deepEqual(Object.fromEntries(contributions.searchParams), {
    title: "Special:Contributions", target: "ÉXample", namespace: "0", newOnly: "1", limit: "500",
  });
  assert.equal(location.searchParams.get("user"), "ÉXample");
  assert.equal(controls.start.value, "2024-01-01");
  assert.equal(controls.end.value, "2026-01-02");
  const visible = () => controls.rows.rows.map(row => row.children[0].children[0].textContent);
  const freshnessCell = index => controls.rows.rows[index].children[2];
  const createdCell = index => controls.rows.rows[index].children[3];
  const emit = data => stream.onmessage({ data: JSON.stringify(data) });
  assert.deepEqual(requests[0].wanted_fields, ["overall", "content_stale"]);
  assert.deepEqual(requests[0].qids, ["Q2", "Q3"]);
  assert.equal(stream.url, "/api/pubsub/sessions/gadget/report/events");
  assert.deepEqual(visible(), ["Q3"]);
  assert.deepEqual(badgeRequests, ["Q3"]);
  await timers.get(250)();
  assert.deepEqual(badgeRequests, ["Q3"]);
  finishBadge();
  await firstRequest;
  const firstBadge = controls.rows.rows[0].children[1].children[0];
  assert.equal(firstBadge.innerHTML, "<svg></svg>");
  listeners.languagechange();
  await timers.get(250)();
  assert.deepEqual(badgeRequests, ["Q3"]);
  const itemTerms = () => controls.rows.rows[0].children[0].children.slice(1)
    .map(node => [node.lang, node.textContent]);
  timers.get(200)();
  await new Promise(setImmediate);
  assert.deepEqual(lookups, [{
    action: "wbgetentities", format: "json", origin: "*", props: "labels|descriptions",
    ids: "Q3", languages: "fr-ca|fr|en-gb|en|mul",
  }]);
  assert.deepEqual(itemTerms(), [["fr", "Univers"], ["en", "All of space and time"]]);
  const description = () => controls.rows.rows[0].children[0].children[2];
  const target = description();
  target.clientHeight = 40;
  target.scrollHeight = 80;
  resize([{ target }]);
  assert.equal(target.title, "All of space and time");
  assert.equal(target.ariaExpanded, "false");
  target.onclick();
  target.clientHeight = 80;
  resize([{ target }]);
  assert.equal(target.disabled, false);
  assert.equal(target.ariaExpanded, "true");
  const segments = () => controls["overview-bar"].children;
  assert.equal(controls["overview-bar"].hidden, false);
  assert.deepEqual(segments().map(s => s.className), ["bucket-none", "bucket-strong", "bucket-unknown"]);
  assert.equal(createdCell(0).textContent, "2025-12-31T23:58:25Z");
  assert.equal(createdCell(0).className, "created");
  assert.equal(createdCell(0).children[0].textContent, " (2 minutes ago)");
  assert.equal(controls.rows.rows[0].children[1].children[1], "NONE");
  assert.equal(freshnessCell(0).className, "freshness");
  assert.equal(freshnessCell(0).title, "Content evaluation may be out of date.");
  assert.match(freshnessCell(0).innerHTML, /aria-label="Stale content evaluation"/);
  assert.equal(controls.rows.rows[0].children[1].className, "classification bucket-none");
  assert.equal(controls.filters.children[3].className, "classification bucket-none");
  assert.equal(controls.filters.children[3].textContent, "NONE 1 (33.3%)");
  emit({ event: "primed", qid_count: 3 });
  emit({ qid: "Q3", overall: "none", content_stale: false });
  timers.get(150)();
  assert.equal(controls.rows.rows[0].children[1].children[0], firstBadge);
  assert.equal(description().ariaExpanded, "true");
  description().onclick();
  assert.equal(description().ariaExpanded, "false");
  resize([{ target: description() }]);
  assert.equal(description().disabled, true);
  assert.equal(controls.rows.rows[0].children[1].children[1], "NONE");
  timers.get(200)();
  assert.equal(lookups.length, 1);
  assert.equal(itemTerms()[0][1], "Univers");
  languages.splice(0, 1);
  listeners.languagechange();
  timers.get(200)();
  await new Promise(setImmediate);
  assert.equal(lookups[1].languages, "en-gb|en|mul");
  assert.deepEqual(visible(), ["Q3"]);
  assert.deepEqual(itemTerms(), []);
  languages.splice(0, 1, "de");
  listeners.languagechange();
  timers.get(200)();
  await new Promise(setImmediate);
  assert.equal(lookups[2].languages, "de|mul|en");
  assert.deepEqual(itemTerms(), [["mul", "Default label"], ["en", "All of space and time"]]);
  assert.ok(!freshnessCell(0).innerHTML);
  assert.ok(!freshnessCell(0).title);
  emit({ qid: "Q2", overall: "empty", content_stale: false });
  emit({ qid: "Q3", overall: "strong", content_stale: false });
  timers.get(150)();
  assert.deepEqual(visible(), ["Q2"]);
  assert.deepEqual(segments().map(s => s.title), ["EMPTY: 1 (33.3%)", "STRONG: 2 (66.7%)"]);
  assert.equal(controls.rows.rows[0].children[1].children[1], "EMPTY");
  assert.equal(controls.rows.rows[0].children[1].className, "classification bucket-empty");
  assert.equal(controls.filters.children[2].textContent, "EMPTY 1 (33.3%)");
  assert.equal(controls.filters.children[3].textContent, "NONE 0 (0%)");
  assert.equal(location.searchParams.get("classes"), "EMPTY,NONE");
  emit({ event: "stream_end" });
  assert.equal(stream.closed, true);
  await timers.get(3000)();
  assert.equal(requests[1].session_id, "report");
  assert.deepEqual(requests[1].qids, ["Q2"]);
  assert.equal(controls.talk.textContent, "Copy talk page link for ÉXample (EMPTY + NONE)");
  await controls.talk.onclick();
  assert.equal(copied, "[https://example.org/user?user=%C3%89Xample&start=2024-01-01&end=2026-01-02 Wikidata items created by ÉXample (EMPTY + NONE)]");
  assert.equal(location.searchParams.get("classes"), "EMPTY,NONE");
  controls["show-all"].onclick();
  assert.equal(location.searchParams.get("classes"), "all");
  assert.equal(controls.filters.children.length, 10);
  assert.ok(controls.filters.children.every(button => button.ariaPressed === "true"));
  await controls.talk.onclick();
  assert.equal(copied, "[https://example.org/user?user=%C3%89Xample&start=2024-01-01&end=2026-01-02 Wikidata items created by ÉXample (EMPTY + NONE)]");
  await controls.share.onclick();
  assert.equal(copied, location.href);
  assert.equal(location.searchParams.get("start"), "2024-01-01");
  assert.equal(location.searchParams.get("end"), "2026-01-02");
  assert.deepEqual(visible(), ["Q2", "Q3", "Q1"]);
  await timers.get(250)();
  assert.equal(badgeRequests.at(-1), "Q2,Q3,Q1");
  assert.equal(createdCell(0).children[0].textContent, " (just now)");
  assert.equal(createdCell(2).children[0].textContent, " (1.5 years ago)");
  assert.equal(controls.rows.rows[0].className, "review");
  assert.equal(controls.rows.rows[1].className, undefined);
  pages.push({ items: [{ qid: "Q42", overall: "none" }], next: null }); // Douglas Adams
  const original = stream;
  await timers.get(3000)();
  assert.deepEqual(requests[2].qids, ["Q2", "Q3", "Q1"]);
  await timers.get(60000)();
  assert.deepEqual(scans, ["0/0", "0/3", "0/2", "3/0"]);
  assert.equal(original.closed, true);
  assert.deepEqual(requests[3].qids, ["Q2", "Q42", "Q3", "Q1"]);
  assert.deepEqual(visible(), ["Q2", "Q42", "Q3", "Q1"]);
  assert.equal(createdCell(1).textContent, "—");
  now += 60000;
  pages.push({ items: [], next: null });
  await timers.get(60000)();
  assert.equal(createdCell(0).children[0].textContent, " (2 minutes ago)");
  assert.equal(requests.length, 4);
  controls.combinations.children[1].onclick();
  assert.deepEqual(visible(), ["Q2", "Q42"]);
  await controls["copy-items"].onclick();
  assert.equal(copied, "{{Q|Q2}}, {{Q|Q42}}");
  assert.equal(controls.feedback.textContent, "2 items copied");
  assert.equal(controls.combinations.children[1].ariaPressed, "true");
  controls.filters.children[2].onclick();
  assert.equal(controls.filters.children[2].ariaPressed, "false");
  assert.equal(controls.combinations.children[1].ariaPressed, "false");
  assert.equal(location.searchParams.get("classes"), "NONE");
  assert.deepEqual(visible(), ["Q42"]);
  await controls["copy-items"].onclick();
  assert.equal(copied, "{{Q|Q42}}");
  assert.equal(controls.feedback.textContent, "1 item copied");
  assert.equal(controls.filters.children[3].textContent, "NONE 1 (25%)");
  assert.equal(controls.status.textContent, "ÉXample · 4 creations · 1 (25%) matching filters");
  controls.filters.children[3].onclick();
  assert.equal(controls["copy-items"].disabled, true);
  assert.deepEqual(segments().map(s => s.style.width), ["25%", "25%", "50%"]);
  controls["show-all"].onclick();
  for (const qid of ["Q2", "Q42"]) emit({ qid, overall: "strong", content_stale: false });
  timers.get(150)();
  assert.deepEqual(visible(), ["Q42", "Q3", "Q2", "Q1"]);
  // Q64 (Berlin) and Q90 (Paris) have dates in the opposite order to their QIDs.
  pages.push({ items: [
    { qid: "Q90", overall: "strong", created: now / 1000 - 60 },
  ], next: 90 });
  pages.push({ items: [
    { qid: "Q64", overall: "strong", created: now / 1000 },
  ], next: null });
  await timers.get(60000)();
  assert.deepEqual(scans.slice(-2), ["42/0", "42/90"]);
  assert.deepEqual(visible(), ["Q90", "Q64", "Q42", "Q3", "Q2", "Q1"]);
  emit({ qid: "Q1", overall: "deleted" });
  emit({ qid: "Q2", overall: "redirect" });
  timers.get(150)();
  assert.deepEqual(visible(), ["Q1", "Q2", "Q90", "Q64", "Q42", "Q3"]);
  assert.deepEqual(segments().map(s => s.className), ["bucket-deleted", "bucket-redirect", "bucket-strong"]);
  // Synthetic ascending IDs exercise a page boundary inside the strong group.
  const extra = Array.from({ length: 100 }, (_, i) => ({ qid: "Q" + (1000 + i), overall: "strong" }));
  pages.push({ items: extra.slice().reverse(), next: null });
  await timers.get(60000)();
  assert.equal(visible().length, 100);
  assert.equal(visible()[2], extra[99].qid);
  controls.next.onclick();
  assert.deepEqual(visible(), [extra[1].qid, extra[0].qid, "Q90", "Q64", "Q42", "Q3"]);
  controls.prev.onclick();
  assert.equal(visible()[99], extra[2].qid);
  pages.push(new Response("no healthy upstream", { status: 503 }));
  await timers.get(60000)();
  assert.match(controls.status.textContent,
    /Report incomplete · 106 creations loaded · Service temporarily unavailable \(HTTP 503\) · Retrying in 5 seconds/);
  assert.equal(controls["overview-bar"].hidden, true);
  assert.ok(controls.filters.children.every(button => !button.textContent.includes("%")));
  pages.push(new Error("Connection interrupted"));
  await timers.get(5000)();
  assert.match(controls.status.textContent, /Connection interrupted · Retrying in 10 seconds/);
  pages.push({ items: [], next: null });
  await timers.get(10000)();
  assert.deepEqual(scans.slice(-3), ["1099/0", "1099/0", "1099/0"]);
  assert.equal(controls["overview-bar"].hidden, false);
  assert.match(controls.status.textContent, /100%/);
  pages.push(Response.json({ detail: "Invalid date" }, { status: 422 }));
  await timers.get(60000)();
  assert.match(controls.status.textContent, /Invalid date \(HTTP 422\) · Retrying in 60 seconds/);
  const submitted = [];
  controls.user.form = { requestSubmit() { submitted.push([controls.start.value, controls.end.value]); } };
  now = Date.parse("2024-02-29T12:00:00Z");
  controls["last-year"].onclick();
  controls["all-dates"].onclick();
  assert.deepEqual(submitted, [["2023-02-28T12:00:00.000Z", "2024-02-29T12:00:00.000Z"], ["", ""]]);
  listeners.pagehide();
  assert.equal(stream.closed, true);
});

test("large reports refill hidden UNKNOWN interest in batches and deduplicate visible items", async () => {
  const controls = {};
  const timers = new Map();
  const requests = [];
  let stream;
  // Synthetic ascending IDs with 100 visible review items and 650 hidden pending items.
  const id = i => "Q" + (1000000 + i);
  const rows = Array.from({ length: 451355 }, (_, i) =>
    [id(i), i < 100 ? "none" : i < 750 ? (i === 100 ? "not-at-risk" : "unknown") : "strong"]);
  runInNewContext(script, {
    URLSearchParams, location: new URL("https://example.org/user?user=Example"),
    history: { replaceState() {} }, window: { addEventListener() {} },
    document: { getElementById(key) { return controls[key] ??= element(); }, createElement: element },
    ResizeObserver: class { disconnect() {} observe() {} },
    AbortSignal, navigator: { languages: ["en"] },
    setTimeout(fn, ms) { timers.set(ms, fn); return ms; },
    clearTimeout(ms) { timers.delete(ms); },
    EventSource: class {
      constructor() { stream = this; }
      close() { this.closed = true; }
    },
    async fetch(url, options) {
      if (url !== "/subscribe") return { ok: true, json: async () => ({ rows: rows.slice().reverse(), next: null }) };
      requests.push(JSON.parse(options.body).qids);
      return { ok: true, json: async () => ({ subscription_id: "large" }) };
    },
  });
  await new Promise(setImmediate);
  assert.equal(requests.length, 1);
  assert.match(controls.status.textContent, /451,355 creations/);
  assert.deepEqual(new Set(requests[0]), new Set(rows.slice(0, 600).map(row => row[0])));
  assert.equal(requests[0].length, 600);
  const first = stream;
  for (let i = 100; i < 150; i++) {
    stream.onmessage({ data: JSON.stringify({ qid: id(i), overall: "strong" }) });
  }
  timers.get(150)();
  assert.equal(requests.length, 1);
  await timers.get(3000)();
  assert.equal(first.closed, true);
  assert.equal(requests.length, 2);
  assert.deepEqual(requests[1].slice(0, 500), rows.slice(150, 650).map(row => row[0]));
  assert.equal(requests[1].length, 600);
  // The first UNKNOWN page adds 100 items. The second is already in the batch.
  controls.filters.children[2].onclick();
  controls.filters.children[3].onclick();
  controls.filters.children[9].onclick();
  await timers.get(3000)();
  assert.equal(requests[2].length, 600);
  assert.ok(requests[2].includes(id(749)));
  controls.next.onclick();
  await timers.get(3000)();
  assert.deepEqual(requests[3], rows.slice(150, 650).map(row => row[0]));
  controls.next.onclick();
  await timers.get(3000)();
  assert.equal(requests.length, 4);
  stream.onerror();
  await timers.get(3000)();
  stream.onerror();
  await timers.get(6000)();
  assert.equal(requests.length, 6);

  // Stalled UNKNOWNs must not monopolize interest across report polls.
  stream.onmessage({ data: JSON.stringify({ event: "primed", qid_count: 500 }) });
  await timers.get(60000)();
  assert.deepEqual(requests[6].slice(0, 100), rows.slice(650, 750).map(row => row[0]));
  assert.deepEqual(requests[6].slice(100, 500), rows.slice(150, 550).map(row => row[0]));
  assert.ok(requests[6].includes(id(549)));
});

test("combined counts share the report denominator and select the matching classes", () => {
  const parent = element();
  const selected = new Set();
  const combos = runInNewContext(combinations + "\nreportCombinations", {
    document: { createElement: element },
  }).create(parent, names => {
    selected.clear();
    for (const name of names) selected.add(name);
    combos.markSelection(selected);
  });
  const counts = { DELETED: 1, REDIRECT: 2, EMPTY: 3, NONE: 4 };
  combos.update(name => counts[name], 20);
  assert.deepEqual(parent.children.map(button => button.children.at(-1).textContent),
    ["REMOVED 3 · 15%", "AT-RISK 7 · 35%", "PROBLEM 10 · 50%"]);
  combos.update(name => counts[name] * 1000, 20000);
  assert.equal(parent.children[2].children.at(-1).textContent, "PROBLEM 10,000 · 50%");
  const members = [["DELETED", "REDIRECT"], ["EMPTY", "NONE"], Object.keys(counts)];
  parent.children.forEach((button, i) => {
    button.onclick();
    assert.deepEqual([...selected], members[i]);
    assert.deepEqual(button.children.slice(0, -1).map(dot => dot.title), members[i]);
    assert.equal(button.ariaPressed, "true");
    assert.equal(parent.children.filter(b => b.ariaPressed === "true").length, 1);
  });
});
