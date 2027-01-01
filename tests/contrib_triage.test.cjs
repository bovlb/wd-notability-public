const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { test } = require("node:test");
const { runInNewContext } = require("node:vm");

const script = readFileSync(require.resolve("../server/static/contribTriage.js"), "utf8");

function indicator(badges) {
  const el = { style: {}, setAttribute(key, value) { this[key] = value; } };
  const context = {
    mw: { Api: class {}, config: { get: key => key === "wgCanonicalSpecialPageName" ? "Contributions" : [] } },
    location: { search: "?newOnly=1" }, URLSearchParams,
    document: {
      getElementById: () => el,
      querySelectorAll: () => badges.map(fields => ({
        getAttribute: name => fields[name],
        querySelector(selector) {
          const field = selector.split('"')[1];
          return field in fields ? { getAttribute: () => fields[field] } : null;
        },
      })),
    },
  };
  runInNewContext(script.split("// ---------- Init")[0] + "globalThis.update = updateBadgeReadinessIndicator; })();", context);
  context.update();
  return el;
}

test("triage reports successive milestones across all badges", () => {
  const complete = { n: "none", n1: "none", n2a: "none", n2b: "none", n3: "none" };
  assert.equal(indicator([]).textContent, "");
  assert.equal(indicator([{ n: "not-at-risk" }]).textContent, "✓");
  assert.equal(indicator([complete, { n: "unknown", n1: "none" }]).textContent, "");
  const result = indicator([complete, { n: "unknown", n2a: "weak" }]);
  assert.equal(result.textContent, "✓");
  assert.equal(result.title, "At-risk assessment: 2/2\nOverall classification: 1/2\nBadge completion: 1/2");
  assert.equal(result["aria-label"], result.title);
  assert.equal(indicator([{ n3: "unknown", "data-positive-n3": "true" }]).textContent, "✓");
  assert.equal(indicator([{ n3: "partial-strong" }]).textContent, "✓");
  assert.equal(indicator([complete, { n: "strong", n3: "unknown" }]).textContent, "✓✓");
  assert.equal(indicator([complete]).textContent, "✓✓✓");
});

test("deleted items, redirects and white claim zones", () => {
  assert.equal(indicator([{ is_deleted: "true" }]).textContent, "✓✓✓");
  assert.equal(indicator([{ redirect: "true" }]).textContent, "✓✓");
  assert.equal(indicator([{ n: "none", n1: "none", n3: "none", has_claims: "false" }]).textContent, "✓✓✓");
});
