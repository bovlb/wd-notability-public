const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const { runInNewContext } = require("node:vm");

const combinations = readFileSync(require.resolve("../server/static/report-combinations.js"), "utf8");
const script = combinations + readFileSync(require.resolve("../server/static/creations.js"), "utf8");
const start = "2024-01-09T23:00:00.000Z";

async function openReport(params, body) {
  const location = new URL("https://example.org/creations");
  location.search = new URLSearchParams({ start, end: start, ...params });
  const controls = {};
  let request;
  runInNewContext(script, {
    URL, URLSearchParams, console,
    window: {
      location, addEventListener() {},
      history: { replaceState(_, title, href) { location.href = href; } },
    },
    document: {
      getElementById(id) {
        return controls[id] ??= { dataset: {}, classList: { add() {}, remove() {} }, addEventListener() {} };
      },
    },
    async fetch(url) {
      request = new URL(url, location);
      return { ok: false, status: 422, json: async () => JSON.parse(body) };
    },
  });
  await new Promise(setImmediate);
  return { request, location, controls };
}

test("equal Outreach dates expand to one day in the request, form and shared link", async () => {
  const { request, location, controls } = await openReport({ event_url: "https://outreachdashboard.wmflabs.org/" }, "");
  assert.equal(request.searchParams.get("start"), "2024-01-09T23:00:00Z");
  assert.equal(request.searchParams.get("end"), "2024-01-10T23:00:00Z");
  assert.equal(controls.end.value, "2024-01-10T23:00:00.000Z");
  assert.equal(location.searchParams.get("end"), controls.end.value);
  assert.equal(controls.status.textContent, "population request failed: 422");
});

test("ordinary equal dates retain API validation and show the reason", async () => {
  const detail = "start must be earlier than end";
  const { request, controls } = await openReport({}, JSON.stringify({ detail }));
  assert.equal(request.searchParams.get("start"), request.searchParams.get("end"));
  assert.equal(controls.status.textContent, detail);
});

test("one-day roster links open the same user report window as the event", async () => {
  const controls = {};
  function element() {
    return {
      children: [], value: "", classList: { add() {}, remove() {} },
      appendChild(child) { this.children.push(child); },
      append(...children) { this.children.push(...children); },
      setAttribute(name, value) { this[name] = value; }, addEventListener(name, fn) { this[name] = fn; },
    };
  }
  const data = { start, end: start, participants: ["A & B"], source_url: "https://example.org" };
  runInNewContext(readFileSync(require.resolve("../server/static/outreach-event.js"), "utf8"), {
    URL, URLSearchParams, window: { location: { search: "" } },
    document: {
      getElementById(id) { return controls[id] ??= element(); },
      createElement: element, createTextNode: String,
    },
    async fetch() { return { ok: true, json: async () => data }; },
  });
  await controls["event-form"].submit({ preventDefault() {} });
  const link = controls["user-list"].children[0].children[1];
  assert.ok(link.innerHTML.includes('/static/user-report.svg'));
  assert.match(link.title, /User report for A & B/);
  assert.equal(link["aria-label"], link.title);
  assert.equal(new URL(link.href, data.source_url).pathname, "/user");
  const params = new URL(link.href, data.source_url).searchParams;
  assert.equal(params.get("user"), "A & B");
  assert.equal(params.get("start"), start);
  assert.equal(params.get("end"), "2024-01-10T23:00:00.000Z");
});

for (const reportType of ["instructor", "campaign"]) {
  test(`${reportType} bars use cached counts and link to the full event without subscribing`, async () => {
    const campaign = reportType === "campaign";
    const params = campaign ? { url: "https://outreachdashboard.wmflabs.org/campaigns/Almería/programs" } : { user: "Example" };
    const events = ["Event", "Other", "Empty", "Failed"].map(title => ({ slug: "School/" + title, title }));
    function element() {
      return { children: [], style: {}, set textContent(value) { this.children = []; this.text = value; },
        get textContent() { return this.text; }, append(child) { this.children.push(child); } };
    }
    const main = element();
    const userReport = { hidden: true };
    const profile = { hidden: true };
    const elements = { main, "#user-report": userReport, "#instructor-dashboard": profile };
    const requests = [];
    runInNewContext(combinations + readFileSync(require.resolve("../server/static/instructor.js"), "utf8"), {
      URLSearchParams, location: { pathname: "/creations/" + reportType, search: "?" + new URLSearchParams(params) },
      document: { querySelector: selector => elements[selector] ?? element(), createElement: element },
      async fetch(url) {
        requests.push(url);
        if (url.endsWith("Empty")) return { ok: true, json: async () => ({
          counts: {}, item_ids: {}, start, end: "2024-01-11", editors: ["A & B"],
        }) };
        if (url.endsWith("Failed")) throw new Error("Unavailable");
        if (url.endsWith("Other")) return { ok: true, json: async () => ({
          counts: { strong: 2 }, item_ids: { strong: [4, 5] }, start, end: "2024-01-11", editors: [],
        }) };
        return { ok: true, json: async () => requests.length === 1
          ? (campaign ? { events, title: "Almería", source_url: params.url } : events)
          : { counts: { "partial-weak": 1, strong: 3 }, item_ids: { "partial-weak": [1], strong: [2, 3, 4] },
              start, end: "2024-01-11", editors: ["A & B", "C"], source_url: "School/Event" } };
      },
    });
    await new Promise(setImmediate);
    assert.equal(profile.hidden, campaign);
    assert.equal(profile.href, campaign ? undefined : "https://outreachdashboard.wmflabs.org/users/Example");
    assert.equal(userReport.hidden, campaign);
    assert.equal(userReport.href, campaign ? undefined : "/user?user=Example");
    assert.deepEqual(requests, ["/api/outreach/" + reportType + "?" + new URLSearchParams(params),
      ...["Event", "Other", "Empty", "Failed"].map(title => "/api/outreach/event/summary?url=School%2F" + title)]);
    const [title, summary] = main.children[0].children;
    assert.equal(title.textContent, "Overall total");
    assert.equal(main.children[0].children[2].children[2].children.at(-1).textContent, "PROBLEM 0 · 0%");
    assert.equal(summary.textContent, "3 of 4 events · 5 items");
    assert.equal(summary.children[1].children[1].textContent, "STRONG 4 (80%)");
    assert.match(summary.children[2].textContent, /Partial total/);
    const empty = main.children[3].children[1];
    assert.match(empty.textContent, /0 items$/);
    assert.equal(empty.children.length, 0);
    const [header, detail] = main.children[1].children;
    for (const [index, event] of events.entries()) {
      const [, dashboard, roster] = main.children[index + 1].children[0].children;
      assert.equal(dashboard.textContent, "Outreach Dashboard");
      assert.equal(dashboard.href, "https://outreachdashboard.wmflabs.org/courses/" + event.slug);
      assert.equal(roster.textContent, "Event report");
      assert.equal(roster.href, "/creations/event?" + new URLSearchParams({ url: event.slug }));
    }
    const heading = header.children[0];
    const report = new URL(heading.children[0].href, "https://example.org");
    assert.equal(report.pathname, "/creations");
    assert.deepEqual(report.searchParams.getAll("creator"), ["A & B", "C"]);
    assert.match(detail.textContent, /4 items/);
    assert.equal(detail.children[0].children[1].style.width, "75%");
    assert.equal(detail.children[0].children[1].title, "STRONG 3 (75%)");
    assert.equal(detail.children[1].children[0].textContent, "PARTIAL-WEAK 1 (25%)");
  });
}

test("large NONE reports combine creators across pages and link to filtered items without subscribing", async () => {
  const location = new URL("https://example.org/creations?start=2023-01-01&end=2023-02-01&group_by=user&bucket_sort=none_desc");
  const controls = {};
  function element() {
    return {
      children: [], dataset: {}, style: {}, classList: { add() {}, remove() {} },
      appendChild(child) { this.children.push(child); }, append(child) { this.children.push(child); },
      replaceChildren() { this.children = []; }, setAttribute() {}, addEventListener() {},
    };
  }
  const requests = [];
  const row = (creator, overall, count) => ({ creator, overall, count, creation_time: "2023-01-01T00:00:00Z" });
  const pages = [
    { summary: [row("Alice", "none", 3), row("Bob", "none", 4), row("Other", "strong", 9993)],
      next: { start: "2023-01-01T00:01:00Z", first_qid: 123 } },
    { summary: [row("Alice", "none", 5)], next: null },
  ];
  runInNewContext(script, {
    URL, URLSearchParams, console,
    window: { location, addEventListener() {}, history: { replaceState() {} } },
    document: {
      getElementById(id) { return controls[id] ??= element(); },
      createElement: element, createTextNode: String,
    },
    async fetch(url) {
      requests.push(new URL(url, location));
      return { ok: true, json: async () => pages.shift() };
    },
  });
  await new Promise(setImmediate);
  assert.equal(requests.length, 2);
  assert.equal(requests[0].searchParams.get("summarize_large"), "true");
  assert.equal(requests[1].searchParams.get("first_qid"), "123");
  assert.equal(controls.status.textContent, "Cached counts loaded. Reload to refresh.");
  assert.equal(controls["population-count"].textContent, "Population: 10,005");
  const rows = controls["timeline-grid"].children;
  assert.equal(rows.length, 2);
  const link = rows[0].children[0].children[1];
  assert.equal(link.textContent, "8 NONE");
  assert.deepEqual(Object.fromEntries(new URL(link.href, location).searchParams),
    { user: "Alice", classes: "NONE", start: "2023-01-01T00:00:00Z", end: "2023-02-01T00:00:00Z" });
});

test("quality ranks by problem share, then at-risk share, then individual classes", () => {
  const context = {};
  runInNewContext(script.slice(0, script.indexOf("  run().catch")) +
    "globalThis.compare = (a, b) => compareGroups(a, b, 'strong_rate_asc');})();", context);
  const group = (label, total, counts) => ({ label, total, bucketCounts: new Map(Object.entries(counts)) });
  const groups = [
    group("removed", 10, { DELETED: 5, STRONG: 5 }),
    group("none", 20, { NONE: 10, STRONG: 10 }),
    group("empty", 10, { EMPTY: 5, STRONG: 5 }),
    group("mixed", 10, { REDIRECT: 2, NONE: 4, STRONG: 4 }),
    group("lower share", 100, { DELETED: 40, STRONG: 60 }),
  ];
  assert.deepEqual(groups.sort(context.compare).map(group => group.label),
    ["mixed", "empty", "none", "removed", "lower share"]);
});

test("temporary accounts and legacy IPs share one optional unlinked group", () => {
  const context = { URL };
  runInNewContext(script.slice(0, script.indexOf("  run().catch")) +
    "Object.assign(globalThis, { groupLabelForItem, contributionsUrlForUser });})();", context);
  const label = (creator, enabled) => context.groupLabelForItem(
    { creator }, null, "user", { aggregate_temporary_users: enabled });
  for (const name of ["~2026-12345", "192.0.2.1", "2001:DB8:0:0:0:0:0:1", "2001:db8::1", "::ffff:192.0.2.1"]) {
    assert.equal(label(name, true), "Temporary and IP users");
    assert.equal(label(name, false), name);
  }
  assert.equal(context.contributionsUrlForUser(label("192.0.2.1", true)), null);
  for (const name of ["Alice", "192.0.2.999", "1.2.3", "Editor:Test", "2001:::1", "192.0.2.1 bot"]) {
    assert.equal(label(name, true), name);
  }
});
