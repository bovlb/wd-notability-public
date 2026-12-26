const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const { runInNewContext } = require("node:vm");

const script = readFileSync(require.resolve("../server/static/creations.js"), "utf8");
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
        return controls[id] ??= { dataset: {}, classList: { add() {} }, addEventListener() {} };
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
    URL, URLSearchParams,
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
