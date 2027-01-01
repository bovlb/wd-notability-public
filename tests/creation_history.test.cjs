const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const {test} = require("node:test");
const {runInNewContext} = require("node:vm");

test("history fills missing months, rescales selected classes and never subscribes", async () => {
  const controls = {};
  const requests = [];
  function element() {
    return {
      children: [], style: {},
      append(...children) { this.children.push(...children); },
      setAttribute(key, value) { this[key] = value; },
      removeAttribute(key) { delete this[key]; },
      replaceChildren() { this.children = []; },
      insertRow() { const row = element(); this.append(row); return row; },
      insertCell() { const cell = element(); this.append(cell); return cell; },
    };
  }
  const script = readFileSync(require.resolve("../server/static/creation-history.js"), "utf8");
  runInNewContext(script, {
    document: {getElementById(name) { return controls[name] ??= element(); }, createElement: element},
    async fetch(url) {
      requests.push(url);
      return {ok: true, json: async () => ({
        first: "2024-12",
        refreshed: {"2024-12": "2025-03-01T02:15:00Z", "2025-02": "2025-03-01T03:30:00Z",
          "2025-03": "2025-03-02T00:01:00Z"},
        started: "2025-03-02T00:00:00Z", finished: "2025-03-02T00:01:00Z", undated: 3,
        months: {"2024-12": {strong: 10, none: 2}, "2025-02": {empty: 4, strong: 3}, "2025-03": {strong: 7}},
      })};
    },
  });
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(controls.total.textContent, "26 creations · 4 months");
  assert.equal(controls.rows.children.length, 4);
  assert.equal(controls.rows.children[0].children[5].children[0].href,
    "/creations?start=2024-12-01&end=2025-01-01&group_by=user&bucket_sort=none_desc");
  assert.equal(controls.rows.children[1].children[1].textContent, "—");
  assert.equal(controls.rows.children[1].children.at(-1).textContent, "Pending");
  assert.equal(controls.rows.children[0].children.at(-1).textContent, "2025-03-01T02:15");
  assert.match(controls.detail.textContent, /2025-03 · 7 total/);
  controls.review.onclick();
  assert.equal(controls.total.textContent, "6 creations · 4 months");
  assert.equal(controls.plot.children[0].children[0].style.height, "50%");
  controls.share.checked = true;
  controls.share.onchange();
  assert.equal(controls.plot.children[0].children[0].style.height, "100%");
  controls.plot.children[0].onfocus();
  assert.match(controls.detail.textContent, /2024-12 · 2 total · NONE 2/);
  const cells = row => row.children.map(cell => cell.textContent);
  controls.period.value = "year";
  controls.period.onchange();
  assert.equal(controls.total.textContent, "6 creations · 2 years");
  assert.deepEqual(cells(controls.rows.children[0]), ["2024", "2", "0", "2"]);
  assert.deepEqual(cells(controls.rows.children[1]), ["2025", "4", "4", "0"]);
  assert.deepEqual(cells(controls.foot.children[0]), ["Grand total", "6", "4", "2"]);
  controls.period.value = "total";
  controls.period.onchange();
  assert.equal(controls.plot.children.length, 1);
  assert.equal(controls.foot.children.length, 0);
  assert.deepEqual(cells(controls.rows.children[0]), ["Grand total", "6", "4", "2"]);
  assert.match(controls.detail.textContent, /EMPTY 4 \(66.7%\)/);
  controls.all.onclick();
  assert.equal(controls.total.textContent, "26 creations · Grand total");
  controls.period.value = "year";
  controls.period.onchange();
  assert.equal(cells(controls.rows.children[1])[1], "14");
  assert.equal(cells(controls.foot.children[0])[1], "26");
  controls.period.value = "month";
  controls.period.onchange();
  assert.equal(controls.plot.children.length, 4);
  assert.deepEqual(requests, ["/api/creations/history"]);
});
