const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const { runInNewContext } = require("node:vm");

const script = readFileSync(require.resolve("../server/static/user-report.js"), "utf8");

test("interest covers every batch and live classes move items into and out of the report", async () => {
  const location = new URL("https://example.org/user?user=éXample&start=2024-01-01&end=2026-01-02");
  const controls = {};
  const listeners = {};
  const timers = new Map();
  const requests = [];
  const lookups = [];
  const languages = ["fr-CA", "en-GB"];
  let stream;
  let copied;
  const scans = [];
  const progress = [];
  const summaries = [];
  let now = Date.parse("2026-01-01T00:00:00Z");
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
  // Q1 (universe), Q2 (Earth), Q3 (life) are sample records.
  const pages = [
    { items: [
      { qid: "Q1", overall: "none", stale: true, created: now / 1000 - 95 },
    ], next: 1 },
    { items: [
      { qid: "Q2", overall: "unknown", created: now / 1000 - 30 },
    ], next: 2 },
    { items: [{ qid: "Q3", overall: "strong", created: now / 1000 - 550 * 86400 }], next: null },
  ];
  runInNewContext(script, {
    URLSearchParams, location,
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
          Q1: { // universe
            labels: {
              fr: { language: "fr", value: "Univers" },
              en: { language: "en", value: "Universe" },
              mul: { language: "mul", value: "Default label" },
            },
            descriptions: { en: { language: "en", value: "All of space and time" } },
          },
        } }) };
      }
      if (url !== "/subscribe") {
        assert.equal(new URL(url, location).searchParams.get("user"), "ÉXample");
        assert.equal(new URL(url, location).searchParams.get("start"), "2024-01-01");
        assert.equal(new URL(url, location).searchParams.get("end"), "2026-01-02");
        progress.push(controls.status.textContent);
        summaries.push([
          controls.filters.children[3].textContent,
          controls["overview-bar"].hidden,
        ]);
        scans.push(new URL(url, location).searchParams.get("after"));
        const page = pages.shift();
        if (page instanceof Error) throw page;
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
  assert.equal(controls.user.value, "ÉXample");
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
  assert.deepEqual(requests[0].qids, ["Q1", "Q2", "Q3"]);
  assert.equal(stream.url, "/api/pubsub/sessions/gadget/report/events");
  assert.deepEqual(visible(), ["Q1"]);
  const itemTerms = () => controls.rows.rows[0].children[0].children.slice(1)
    .map(node => [node.lang, node.textContent]);
  timers.get(200)();
  await new Promise(setImmediate);
  assert.deepEqual(lookups, [{
    action: "wbgetentities", format: "json", origin: "*", props: "labels|descriptions",
    ids: "Q1", languages: "fr-ca|fr|en-gb|en|mul",
  }]);
  assert.deepEqual(itemTerms(), [["fr", "Univers"], ["en", "All of space and time"]]);
  const segments = () => controls["overview-bar"].children;
  assert.equal(controls["overview-bar"].hidden, false);
  assert.deepEqual(segments().map(s => s.className), ["bucket-none", "bucket-strong", "bucket-unknown"]);
  assert.equal(createdCell(0).textContent, "2025-12-31T23:58:25Z");
  assert.equal(createdCell(0).className, "created");
  assert.equal(createdCell(0).children[0].textContent, " (2 minutes ago)");
  assert.equal(controls.rows.rows[0].children[1].textContent, "NONE");
  assert.equal(freshnessCell(0).className, "freshness");
  assert.equal(freshnessCell(0).title, "Content evaluation may be out of date.");
  assert.match(freshnessCell(0).innerHTML, /aria-label="Stale content evaluation"/);
  assert.equal(controls.rows.rows[0].children[1].className, "classification bucket-none");
  assert.equal(controls.filters.children[3].className, "classification bucket-none");
  assert.equal(controls.filters.children[3].textContent, "NONE 1 (33.3%)");
  emit({ event: "primed", qid_count: 3 });
  emit({ qid: "Q1", overall: "none", content_stale: false });
  timers.get(150)();
  assert.equal(controls.rows.rows[0].children[1].textContent, "NONE");
  timers.get(200)();
  assert.equal(lookups.length, 1);
  assert.equal(itemTerms()[0][1], "Univers");
  languages.splice(0, 1);
  listeners.languagechange();
  timers.get(200)();
  await new Promise(setImmediate);
  assert.equal(lookups[1].languages, "en-gb|en|mul");
  assert.deepEqual(visible(), ["Q1"]);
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
  emit({ qid: "Q1", overall: "strong", content_stale: false });
  timers.get(150)();
  assert.deepEqual(visible(), ["Q2"]);
  assert.deepEqual(segments().map(s => s.title), ["EMPTY: 1 (33.3%)", "STRONG: 2 (66.7%)"]);
  assert.equal(controls.rows.rows[0].children[1].textContent, "EMPTY");
  assert.equal(controls.rows.rows[0].children[1].className, "classification bucket-empty");
  assert.equal(controls.filters.children[2].textContent, "EMPTY 1 (33.3%)");
  assert.equal(controls.filters.children[3].textContent, "NONE 0 (0%)");
  assert.equal(location.searchParams.get("classes"), "EMPTY,NONE");
  emit({ event: "stream_end" });
  assert.equal(stream.closed, true);
  await timers.get(3000)();
  assert.equal(requests[1].session_id, "report");
  assert.equal(controls.talk.textContent, "Copy talk page link for ÉXample (EMPTY + NONE)");
  await controls.talk.onclick();
  assert.equal(copied, "[https://example.org/user?user=%C3%89Xample&start=2024-01-01&end=2026-01-02 Wikidata items created by ÉXample (EMPTY + NONE)]");
  assert.equal(location.searchParams.get("classes"), "EMPTY,NONE");
  controls["show-all"].onclick();
  assert.equal(location.searchParams.get("classes"), "all");
  assert.equal(controls.filters.children.length, 9);
  assert.ok(controls.filters.children.every(button => button.ariaPressed === "true"));
  await controls.talk.onclick();
  assert.equal(copied, "[https://example.org/user?user=%C3%89Xample&start=2024-01-01&end=2026-01-02 Wikidata items created by ÉXample (EMPTY + NONE)]");
  await controls.share.onclick();
  assert.equal(copied, location.href);
  assert.equal(location.searchParams.get("start"), "2024-01-01");
  assert.equal(location.searchParams.get("end"), "2026-01-02");
  assert.deepEqual(visible(), ["Q2", "Q3", "Q1"]);
  assert.equal(createdCell(0).children[0].textContent, " (just now)");
  assert.equal(createdCell(1).children[0].textContent, " (1.5 years ago)");
  assert.equal(controls.rows.rows[0].className, "review");
  assert.equal(controls.rows.rows[1].className, undefined);
  pages.push({ items: [{ qid: "Q42", overall: "none" }], next: null }); // Douglas Adams
  const original = stream;
  await timers.get(60000)();
  assert.deepEqual(scans, ["0", "1", "2", "3"]);
  assert.equal(original.closed, true);
  assert.deepEqual(requests[2].qids, ["Q1", "Q2", "Q3", "Q42"]);
  assert.deepEqual(visible(), ["Q2", "Q42", "Q3", "Q1"]);
  assert.equal(createdCell(1).textContent, "—");
  now += 60000;
  pages.push({ items: [], next: null });
  await timers.get(60000)();
  assert.equal(createdCell(0).children[0].textContent, " (2 minutes ago)");
  assert.equal(requests.length, 3);
  controls["show-review"].onclick();
  assert.deepEqual(visible(), ["Q2", "Q42"]);
  await controls["copy-items"].onclick();
  assert.equal(copied, "{{Q|Q2}}, {{Q|Q42}}");
  assert.equal(controls.feedback.textContent, "2 items copied");
  assert.equal(controls["show-review"].ariaPressed, "true");
  controls.filters.children[2].onclick();
  assert.equal(controls.filters.children[2].ariaPressed, "false");
  assert.equal(controls["show-review"].ariaPressed, "false");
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
    { qid: "Q64", overall: "strong", created: now / 1000 },
    { qid: "Q90", overall: "strong", created: now / 1000 - 60 },
  ], next: null });
  await timers.get(60000)();
  assert.deepEqual(visible(), ["Q90", "Q64", "Q42", "Q3", "Q2", "Q1"]);
  emit({ qid: "Q1", overall: "deleted" });
  emit({ qid: "Q2", overall: "redirect" });
  timers.get(150)();
  assert.deepEqual(visible(), ["Q1", "Q2", "Q90", "Q64", "Q42", "Q3"]);
  assert.deepEqual(segments().map(s => s.className), ["bucket-deleted", "bucket-redirect", "bucket-strong"]);
  // Synthetic ascending IDs exercise a page boundary inside the strong group.
  const extra = Array.from({ length: 100 }, (_, i) => ({ qid: "Q" + (1000 + i), overall: "strong" }));
  pages.push({ items: extra, next: null });
  await timers.get(60000)();
  assert.equal(visible().length, 100);
  assert.equal(visible()[2], extra[99].qid);
  controls.next.onclick();
  assert.deepEqual(visible(), [extra[1].qid, extra[0].qid, "Q90", "Q64", "Q42", "Q3"]);
  controls.prev.onclick();
  assert.equal(visible()[99], extra[2].qid);
  pages.push(new Error("Connection interrupted"));
  await timers.get(60000)();
  assert.match(controls.status.textContent, /Report incomplete/);
  assert.equal(controls["overview-bar"].hidden, true);
  assert.ok(controls.filters.children.every(button => !button.textContent.includes("%")));
  pages.push({ items: [], next: null });
  await timers.get(60000)();
  assert.equal(controls["overview-bar"].hidden, false);
  assert.match(controls.status.textContent, /100%/);
  const submitted = [];
  controls.user.form = { requestSubmit() { submitted.push([controls.start.value, controls.end.value]); } };
  now = Date.parse("2024-02-29T12:00:00Z");
  controls["last-year"].onclick();
  controls["all-dates"].onclick();
  assert.deepEqual(submitted, [["2023-02-28T12:00:00.000Z", "2024-02-29T12:00:00.000Z"], ["", ""]]);
  listeners.pagehide();
  assert.equal(stream.closed, true);
});
