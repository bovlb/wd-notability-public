"use strict";

const percent = new Intl.NumberFormat("en", { style: "percent", maximumFractionDigits: 1 });
const buckets = ["DELETED", "REDIRECT", "EMPTY", "NONE", "PARTIAL-WEAK", "PARTIAL-STRONG", "WEAK", "STRONG", "NOT-AT-RISK", "UNKNOWN"];
const statusLine = document.querySelector("#status");
const campaign = location.pathname === "/creations/campaign";
const input = new URLSearchParams(location.search).get(campaign ? "url" : "user")?.trim();

async function load(path, params) {
  const response = await fetch("/api/outreach/" + path + "?" + new URLSearchParams(params));
  const data = await response.json();
  if (!response.ok) throw new Error(data.detail || "Could not load Outreach data.");
  return data;
}

function append(parent, tag, text, className = "") {
  const element = document.createElement(tag);
  element.textContent = text;
  element.className = className;
  parent.append(element);
  return element;
}

function renderCounts(detail, counts, label) {
  const total = Object.values(counts).reduce((a, b) => a + b, 0);
  detail.textContent = `${label} · ${formatCount(total)} items`;
  if (!total) return;
  const bar = append(detail, "div", "", "bar");
  const legend = append(detail, "div", "", "counts");
  for (const bucket of buckets) {
    const count = counts[bucket.toLowerCase()];
    if (!count) continue;
    const name = "bucket-" + bucket.toLowerCase();
    const segment = append(bar, "span", "", name);
    const share = count / total;
    segment.style.width = (100 * share) + "%";
    segment.title = `${bucket} ${formatCount(count)} (${share < 0.001 ? "<0.1%" : percent.format(share)})`;
    append(legend, "span", segment.title, name);
  }
}

async function renderEvent({ slug, heading, detail, blockStatus }) {
  try {
    const { counts, item_ids, start, end, editors, source_url } = await load("event/summary", { url: slug });
    if (editors.length) {
      const params = new URLSearchParams({
        start, end, group_by: "user", bucket_sort: "strong_rate_asc", event_url: source_url,
      });
      for (const editor of editors) params.append("creator", editor);
      const title = heading.textContent;
      heading.textContent = "";
      append(heading, "a", title).href = "/creations?" + params;
    }
    renderCounts(detail, counts, `${start.slice(0, 10)} – ${end.slice(0, 10)} UTC · ${formatCount(editors.length)} editors`);
    globalThis.wikidataBlocks?.summary(blockStatus, editors);
    return { item_ids, editors };
  } catch (error) {
    detail.textContent = error.message;
  }
}

async function showEvents() {
  document.querySelector("#user").value = input;
  if (!campaign) {
    const userReport = document.querySelector("#user-report");
    userReport.href = "/user?" + new URLSearchParams({ user: input });
    userReport.hidden = false;
    const dashboard = document.querySelector("#instructor-dashboard");
    dashboard.href = "https://outreachdashboard.wmflabs.org/users/" + encodeURIComponent(input.replaceAll("_", " "));
    dashboard.hidden = false;
  }
  statusLine.textContent = "Loading events…";
  const data = campaign ? await load("campaign", { url: input }) : await load("instructor", { user: input });
  const events = campaign ? data.events : data;
  const main = document.querySelector("main");
  if (!events.length) {
    statusLine.textContent = campaign ? `No programs found for ${data.title}.` : `No instructor events found for ${input}.`;
    return;
  }
  if (campaign) {
    statusLine.textContent = `${formatCount(events.length)} programs in `;
    append(statusLine, "a", data.title).href = data.source_url;
  } else {
    statusLine.textContent = `Events for ${input} (${formatCount(events.length)})`;
  }
  const overall = append(main, "article", "");
  append(overall, "h2", "Overall total");
  const summary = append(overall, "div", "Loading counts…");
  const combined = append(overall, "div", "", "combinations");
  const combinations = reportCombinations.create(combined);
  combined.hidden = true;
  append(overall, "small", "Each Wikidata item counts once across all included events.");
  const totals = {};
  const allEditors = new Set();
  const seen = new Set();
  let included = 0;
  const queue = events.map(({ slug, title }) => {
    const article = append(main, "article", "");
    const header = append(article, "header", "");
    const heading = append(header, "h2", title);
    const course = slug.split("/").map(part => {
      try {
        return encodeURIComponent(decodeURIComponent(part));
      } catch {
        return encodeURIComponent(part);
      }
    }).join("/");
    append(header, "a", "Outreach Dashboard").href = "https://outreachdashboard.wmflabs.org/courses/" + course;
    append(header, "a", "Event report").href = "/creations/event?" + new URLSearchParams({ url: slug });
    return { slug, heading, blockStatus: header, detail: append(article, "div", "Loading counts…") };
  });
  // Limit concurrent roster requests and cache reads for large course lists.
  async function worker() {
    while (queue.length) {
      const event = await renderEvent(queue.shift());
      if (!event) continue;
      for (const editor of event.editors) allEditors.add(editor);
      for (const [bucket, ids] of Object.entries(event.item_ids)) {
        for (const id of ids) {
          if (seen.has(id)) continue;
          seen.add(id);
          totals[bucket] = (totals[bucket] || 0) + 1;
        }
      }
      included++;
      combinations.update(name => totals[name.toLowerCase()] || 0, seen.size);
      combined.hidden = false;
      renderCounts(summary, totals, `${formatCount(included)} of ${formatCount(events.length)} events`);
    }
  }
  await Promise.all([worker(), worker(), worker()]);
  if (included) globalThis.wikidataBlocks?.summary(overall, [...allEditors], true);
  if (!included) summary.textContent = "No event counts available.";
  else if (included < events.length) append(summary, "small", "Partial total. Some event counts are unavailable.");
}

if (input) showEvents().catch(error => { statusLine.textContent = error.message; });
