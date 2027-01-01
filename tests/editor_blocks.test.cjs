const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const { runInNewContext } = require("node:vm");

function element() {
  return { children: [], setAttribute(key, value) { this[key] = value; }, append(...nodes) { this.children.push(...nodes); } };
}

function reports(fetch) {
  const context = { fetch, document: { createElement: element }, AbortSignal, URLSearchParams, queueMicrotask };
  runInNewContext(readFileSync(require.resolve("../server/static/editor-blocks.js"), "utf8"), context);
  return context.wikidataBlocks;
}

test("overlapping rosters share lookups and count each blocked editor once", async () => {
  const requests = [];
  const api = reports(async (_, { body }) => {
    requests.push(body.get("bkusers"));
    return { ok: true, json: async () => ({ query: { blocks: [
      { user: "A B", by: "Admin", expiry: "infinity", reason: "Test", partial: true,
        restrictions: { pages: [{ title: "Example" }] } },
      { user: "A B", partial: true, reason: "Another restriction" },
      { user: "C", partial: false },
      { user: "D", expiry: "2000-01-01T00:00:00Z" },
    ] } }) };
  });
  const event = element(), overall = element(), editor = element(), clear = element();
  await Promise.all([api.summary(event, ["A_B", "D"]), api.editor(editor, "A B"), api.editor(clear, "D")]);
  await api.summary(overall, ["A B", "A_B", "C", "D"], true);
  assert.deepEqual(requests, ["A B|D", "C"]);
  const heading = event.children[0].children[0];
  assert.equal(heading.textContent, "🚫 1");
  assert.equal(heading["aria-label"], "1 blocked on Wikidata");
  assert.match(heading.title, /A B — Partial.*Example.*Admin.*Indefinite.*Test/);
  assert.equal(overall.children[0].children[0].textContent, "🚫 2 of 3 editors");
  assert.equal(editor.children[1].textContent, "🚫");
  assert.match(editor.children[1]["aria-label"], /blocked on Wikidata/);
  assert.equal(new URL(editor.children[1].href).searchParams.get("page"), "User:A B");
  assert.equal(clear.children.length, 0);
});

test("batch limits and failed checks are visible without false negatives", async () => {
  const sizes = [];
  const api = reports(async (_, { body }) => {
    sizes.push(body.get("bkusers").split("|").length);
    return { ok: sizes.length === 1, json: async () => ({ query: { blocks: [] } }) };
  });
  const target = element();
  await api.summary(target, Array.from({ length: 51 }, (_, i) => "Editor " + i), true);
  assert.deepEqual(sizes, [50, 1]);
  assert.match(target.children[0], /unavailable for 1 of 51/);
});
