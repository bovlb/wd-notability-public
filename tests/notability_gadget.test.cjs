const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const { runInNewContext } = require("node:vm");

const script = readFileSync(require.resolve("../server/static/notability.js"), "utf8");
const base = "https://example.org";

async function openPage(config) {
  const result = {};
  function element() {
    return {
      dataset: {}, style: {}, classList: { add() {} }, isConnected: true,
      setAttribute(name, value) { this[name] = value; },
      addEventListener(name, fn) { this[name] = fn; },
      appendChild(link) { this.link = link; },
      insertAdjacentHTML() { this.card = element(); },
      querySelector(sel) {
        if (sel === ".notability-badge-hovercard") return this.card;
        if (sel === ".notability-item-link") return this.link;
        return null;
      },
    };
  }
  const title = { dataset: {}, after(badge) { result.badge = badge; } };
  runInNewContext(script, {
    URLSearchParams, jQuery: fn => fn(), console: { debug() {} },
    window: { NOTABILITY_CONFIG: { apiBase: base }, addEventListener() {} },
    document: {
      visibilityState: "visible", head: element(), createElement: element,
      addEventListener() {}, getElementById() { return null; },
      querySelector(sel) {
        if (sel === ".mw-contributions-user-tools") return { append(_, link) { result.tools = link; } };
        return null;
      },
      querySelectorAll(sel) { return sel === ".wikibase-title-id" && config.wbEntityId ? [title] : []; },
    },
    mediaWiki: {
      config: { get: key => config[key] },
      loader: { using: () => Promise.resolve() },
      util: { addPortletLink(port, href) {
        result.menu = { port, href };
        return { querySelector: () => result.menu };
      } },
    },
    MutationObserver: class { observe() {} },
    EventSource: class { constructor() { result.stream = this; } },
    fetch: async () => ({ ok: true, json: async () => ({ subscription_id: "test" }) }),
  });
  await new Promise(setImmediate);
  return result;
}

test("Contributions and user tools link to the relevant editor's report", async () => {
  const config = { wgRelevantUserName: "A & B", wgUserName: "Viewer" };
  const expected = base + "/user?user=A+%26+B";
  const { tools } = await openPage({ ...config, wgCanonicalSpecialPageName: "Contributions" });
  assert.equal(tools.href, expected);
  assert.equal(tools.target, "_blank");
  for (const wgNamespaceNumber of [2, 3]) {
    const { menu } = await openPage({ ...config, wgNamespaceNumber });
    assert.equal(menu.port, "p-tb");
    assert.equal(menu.href, expected);
    assert.equal(menu.rel, "noopener noreferrer");
  }
  assert.deepEqual(await openPage({ wgUserName: "Viewer" }), {});
});

test("badge keeps its item link and escapes the creator's separate report link", async () => {
  const qid = "Q42"; // Douglas Adams
  const { badge, stream } = await openPage({ wbEntityId: qid });
  stream.onmessage({ data: JSON.stringify({ qid, creator: "A & B", content_last_revid: 1 }) });
  assert.equal(badge.link.href, base + "/?qid=" + qid);
  assert.ok(badge.card.innerHTML.includes('href="https://example.org/user?user=A+%26+B"'));
  assert.ok(badge.card.innerHTML.includes(">A &amp; B</a>"));
});
