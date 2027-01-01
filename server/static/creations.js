(function () {
  "use strict";

  const BUCKET_ORDER = [
    "DELETED",
    "REDIRECT",
    "EMPTY",
    "NONE",
    "PARTIAL-WEAK",
    "PARTIAL-STRONG",
    "WEAK",
    "STRONG",
    "NOT-AT-RISK",
    "UNKNOWN",
  ];
  const BUCKET_CLASSES = {
    DELETED: "bucket-deleted",
    REDIRECT: "bucket-redirect",
    EMPTY: "bucket-empty",
    NONE: "bucket-none",
    "PARTIAL-WEAK": "bucket-partial-weak",
    "PARTIAL-STRONG": "bucket-partial-strong",
    WEAK: "bucket-weak",
    STRONG: "bucket-strong",
    "NOT-AT-RISK": "bucket-not-at-risk",
    UNKNOWN: "bucket-unknown",
  };
  const QUALITY_BUCKET_ORDER = [
    "PROBLEM",
    "AT-RISK",
    "REMOVED",
    "DELETED",
    "REDIRECT",
    "EMPTY",
    "NONE",
    "PARTIAL-WEAK",
    "PARTIAL-STRONG",
    "WEAK",
    "NOT-AT-RISK",
    "UNKNOWN",
    "STRONG",
  ];

  const DEFAULT_WINDOW_DAYS = 1;
  const DEFAULT_BUCKET_SORT = "time_desc";
  const EVALUATION_COALESCE_INTERVAL_MS = 100;
  // Creator and creation time are already in the immutable population rows.
  const CREATIONS_WANTED_FIELDS = ["overall"];
  const CONNECTION_STATE_LABELS = {
    loading: "Loading",
    cached: "Cached",
    connecting: "Connecting",
    live: "Live",
    reconnecting: "Reconnecting",
    offline: "Offline",
  };
  const state = {
    population: [],
    cached: false,
    populationByQid: new Map(),
    evaluations: new Map(),
    dashboard: null,
    subscriptionId: null,
    eventSource: null,
    currentQuery: null,
    loadGeneration: 0,
  };
  let teardownHandlersInstalled = false;
  let reconnectTimer = null;
  let evaluationFlushTimer = null;
  let dashboardPaintFrame = null;
  const pendingEvaluations = new Map();

  function qs(id) {
    return document.getElementById(id);
  }

  function setConnectionState(value) {
    const el = qs("connection-status");
    if (!el) return;
    const normalized = Object.prototype.hasOwnProperty.call(CONNECTION_STATE_LABELS, value)
      ? value
      : "offline";
    el.dataset.state = normalized;
    el.textContent = CONNECTION_STATE_LABELS[normalized];
  }

  function clearReconnectTimer() {
    if (reconnectTimer) {
      window.clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
  }

  function scheduleReconnect(subscriptionId, generation) {
    if (!canReconnectStream(subscriptionId, generation)) return;
    setConnectionState("reconnecting");
    clearReconnectTimer();
    reconnectTimer = window.setTimeout(() => {
      reconnectTimer = null;
      openEventStream(subscriptionId, generation);
    }, 1000);
  }

  function isoNow() {
    return new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
  }

  function daysAgoIso(days) {
    const d = new Date(Date.now() - days * 24 * 60 * 60 * 1000);
    return d.toISOString().replace(/\.\d{3}Z$/, "Z");
  }

  function parsePositiveInt(value) {
    const text = String(value ?? "").trim();
    if (!text) return 0;
    const parsed = Number.parseInt(text, 10);
    return Number.isFinite(parsed) && parsed > 0 ? parsed : 0;
  }

  function parseDurationToMs(value) {
    const text = String(value || "").trim().toLowerCase();
    const match = text.match(/^(\d+(?:\.\d+)?)([smhdw])$/);
    if (!match) return null;

    const amount = Number(match[1]);
    if (!Number.isFinite(amount)) return null;

    const unitMs = {
      s: 1000,
      m: 60 * 1000,
      h: 60 * 60 * 1000,
      d: 24 * 60 * 60 * 1000,
      w: 7 * 24 * 60 * 60 * 1000,
    }[match[2]];

    return unitMs ? amount * unitMs : null;
  }

  function resolvePopulationWindow(params) {
    const endText = String(params.end || "").trim() || isoNow();
    const parsedEnd = asUtcDate(endText) || new Date(endText);
    const endDate = Number.isFinite(parsedEnd.getTime()) ? parsedEnd : new Date();

    const startText = String(params.start || "").trim();
    const durationMs = parseDurationToMs(startText);
    const parsedStart = durationMs != null
      ? new Date(endDate.getTime() - durationMs)
      : (asUtcDate(startText) || new Date(startText));
    const startDate = Number.isFinite(parsedStart.getTime()) ? parsedStart : null;

    return {
      start: startDate ? startDate.toISOString().replace(/\.\d{3}Z$/, "Z") : startText,
      end: endDate.toISOString().replace(/\.\d{3}Z$/, "Z"),
    };
  }

  function parseParams() {
    const params = new URLSearchParams(window.location.search);
    const creators = [];
    for (const value of params.getAll("creator")) {
      if (value) creators.push(value);
    }
    const creatorsCsv = params.get("creators");
    if (creatorsCsv) {
      for (const part of creatorsCsv.split(",")) {
        const value = part.trim();
        if (value) creators.push(value);
      }
    }
    const dedupedCreators = Array.from(new Set(creators));
    const start = params.get("start");
    let end = params.get("end");
    // Outreach can supply the same midnight for both ends of a one-day event.
    if (params.get("event_url") && start && end) {
      const eventStart = asUtcDate(start);
      if (eventStart && eventStart.getTime() === asUtcDate(end)?.getTime()) {
        end = new Date(eventStart.getTime() + 24 * 60 * 60 * 1000).toISOString();
      }
    }
    return {
      start: start || daysAgoIso(DEFAULT_WINDOW_DAYS),
      end: end || isoNow(),
      creators: dedupedCreators,
      group_by: params.get("group_by") || "",
      bucket_sort: params.get("bucket_sort") || DEFAULT_BUCKET_SORT,
      min_user_items: parsePositiveInt(params.get("min_user_items")),
      aggregate_temporary_users: params.get("aggregate_temporary_users") === "1",
    };
  }

  function syncControls(params) {
    qs("start").value = params.start;
    qs("end").value = params.end;
    qs("creators").value = params.creators.join(", ");
    qs("group_by").value = params.group_by || "";
    qs("bucket_sort").value = params.bucket_sort || DEFAULT_BUCKET_SORT;
    qs("min_user_items").value = params.min_user_items > 0 ? String(params.min_user_items) : "";
    qs("aggregate_temporary_users").checked = Boolean(params.aggregate_temporary_users);
  }

  function readPopulationControls() {
    return {
      start: qs("start").value.trim(),
      end: qs("end").value.trim(),
      creators: qs("creators").value
        .split(",")
        .map((value) => value.trim())
        .filter(Boolean),
    };
  }

  function readDisplayControls() {
    return {
      group_by: qs("group_by").value || "",
      bucket_sort: qs("bucket_sort").value || DEFAULT_BUCKET_SORT,
      min_user_items: parsePositiveInt(qs("min_user_items").value),
      aggregate_temporary_users: Boolean(qs("aggregate_temporary_users").checked),
    };
  }

  function setStateFromControls() {
    state.currentQuery = readPopulationControls();
    updateUrl(state.currentQuery);
  }

  function updateUrl(params) {
    const url = new URL(window.location.href);
    url.searchParams.set("start", params.start);
    url.searchParams.set("end", params.end);
    if (params.creators.length) {
      url.searchParams.set("creators", params.creators.join(","));
    } else {
      url.searchParams.delete("creators");
    }
    if (params.group_by) {
      url.searchParams.set("group_by", params.group_by);
    } else {
      url.searchParams.delete("group_by");
    }
    if (params.bucket_sort && params.bucket_sort !== DEFAULT_BUCKET_SORT) {
      url.searchParams.set("bucket_sort", params.bucket_sort);
    } else {
      url.searchParams.delete("bucket_sort");
    }
    if (params.min_user_items && params.min_user_items > 0) {
      url.searchParams.set("min_user_items", String(params.min_user_items));
    } else {
      url.searchParams.delete("min_user_items");
    }
    if (params.aggregate_temporary_users) {
      url.searchParams.set("aggregate_temporary_users", "1");
    } else {
      url.searchParams.delete("aggregate_temporary_users");
    }
    window.history.replaceState(null, "", url.toString());
  }

  function asUtcDate(value) {
    if (value == null || value === "") return null;
    if (typeof value === "number" && Number.isFinite(value)) {
      const millis = value < 1e12 ? value * 1000 : value;
      const d = new Date(millis);
      return Number.isFinite(d.getTime()) ? d : null;
    }
    if (typeof value === "string") {
      const text = value.trim();
      if (!text) return null;
      if (/^\d+$/.test(text)) {
        const numeric = Number(text);
        if (!Number.isFinite(numeric)) return null;
        const millis = text.length <= 10 ? numeric * 1000 : numeric;
        const d = new Date(millis);
        return Number.isFinite(d.getTime()) ? d : null;
      }
      const d = new Date(text);
      return Number.isFinite(d.getTime()) ? d : null;
    }
    const d = new Date(value);
    return Number.isFinite(d.getTime()) ? d : null;
  }

  function normalizeBucket(value) {
    const bucket = String(value == null ? "UNKNOWN" : value).toUpperCase().replaceAll("_", "-");
    return Object.prototype.hasOwnProperty.call(BUCKET_CLASSES, bucket) ? bucket : "UNKNOWN";
  }

  function bucketLabel(bucket) {
    return String(bucket || "").replaceAll("_", "-");
  }

  function fieldValue(item, evaluation, field) {
    if (evaluation && evaluation[field] !== undefined) {
      return evaluation[field];
    }
    return item[field];
  }

  function bucketOf(item, evaluation) {
    if (!item) return "UNKNOWN";
    return normalizeBucket(fieldValue(item, evaluation, "overall"));
  }

  function bucketClass(bucket) {
    return BUCKET_CLASSES[bucket] || "bucket-unknown";
  }

  function qualityShare(group, bucket) {
    if (!group.total) return 0;
    const members = reportCombinations.groups[bucket];
    const count = members
      ? members.reduce((sum, name) => sum + (group.bucketCounts.get(name) || 0), 0)
      : group.bucketCounts.get(bucket) || 0;
    return count / group.total;
  }

  function labelFor(item) {
    return item.qid;
  }

  function formatIso(value) {
    const d = asUtcDate(value);
    if (!d) return String(value || "");
    return d.toISOString().replace(/\.\d{3}Z$/, "Z");
  }

  function floorDateToGroup(date, groupBy) {
    const d = new Date(date.getTime());
    d.setUTCMinutes(0, 0, 0);
    if (groupBy === "hour") {
      return d;
    }
    d.setUTCHours(0, 0, 0, 0);
    if (groupBy === "day") {
      return d;
    }
    if (groupBy === "week") {
      const dayOfWeek = (d.getUTCDay() + 6) % 7;
      d.setUTCDate(d.getUTCDate() - dayOfWeek);
      return d;
    }
    if (groupBy === "month") {
      d.setUTCDate(1);
      return d;
    }
    if (groupBy === "year") {
      d.setUTCMonth(0, 1);
      return d;
    }
    return d;
  }

  function groupKeyForDate(date, groupBy) {
    const year = date.getUTCFullYear();
    const month = String(date.getUTCMonth() + 1).padStart(2, "0");
    const day = String(date.getUTCDate()).padStart(2, "0");
    const hour = String(date.getUTCHours()).padStart(2, "0");
    if (groupBy === "hour") return `${year}-${month}-${day} ${hour}:00 UTC`;
    if (groupBy === "week") return `${date.toISOString().slice(0, 10)} week`;
    if (groupBy === "month") return `${year}-${month}`;
    if (groupBy === "year") return String(year);
    return `${year}-${month}-${day}`;
  }

  function autoGroupBy(items) {
    let minTime = null;
    let maxTime = null;
    let seen = 0;
    for (const item of items) {
      const date = asUtcDate(item.creation_time);
      if (!date) continue;
      const time = date.getTime();
      if (!Number.isFinite(time)) continue;
      seen += 1;
      if (minTime == null || time < minTime) {
        minTime = time;
      }
      if (maxTime == null || time > maxTime) {
        maxTime = time;
      }
    }
    if (seen < 2 || minTime == null || maxTime == null) return "day";

    const spanMs = maxTime - minTime;
    const spanHours = spanMs / (60 * 60 * 1000);
    if (spanHours <= 72) return "hour";
    if (spanHours <= 90 * 24) return "day";
    if (spanHours <= 3 * 365 * 24) return "week";
    if (spanHours <= 10 * 365 * 24) return "month";
    return "year";
  }

  function effectiveGroupBy(items, params) {
    const explicit = params.group_by || "";
    if (explicit) return explicit;
    return autoGroupBy(items);
  }

  const temporaryGroup = "Temporary and IP users";

  function isTemporaryOrIp(creator) {
    const name = creator.trim();
    if (name.startsWith("~")) return true;
    if (/^\d{1,3}(?:\.\d{1,3}){3}$/.test(name)) {
      return name.split(".").every(part => Number(part) <= 255 && String(Number(part)) === part);
    }
    if (!name.includes(":") || !/^[a-f\d:.]+$/i.test(name)) return false;
    // Let the browser validate IPv6, including compressed and mixed forms.
    try {
      new URL("http://[" + name + "]/");
      return true;
    } catch {
      return false;
    }
  }

  function groupLabelForItem(item, evaluation, groupBy, params) {
    if (groupBy === "user") {
      const creator = fieldValue(item, evaluation, "creator") || "Unknown creator";
      if (params.aggregate_temporary_users && typeof creator === "string" && isTemporaryOrIp(creator)) {
        return temporaryGroup;
      }
      return creator;
    }
    const d = asUtcDate(fieldValue(item, evaluation, "creation_time"));
    if (!d) return "Unknown";
    return groupKeyForDate(floorDateToGroup(d, groupBy), groupBy);
  }

  function groupSortTime(item, evaluation, groupBy) {
    const liveTimestamp = asUtcDate(evaluation?.timestamp);
    const creationTime = asUtcDate(fieldValue(item, evaluation, "creation_time"));
    const sortDate = liveTimestamp || creationTime;
    if (groupBy === "user") {
      return sortDate;
    }
    const d = sortDate;
    return d ? floorDateToGroup(d, groupBy) : null;
  }

  function contributionsUrlForUser(userName) {
    const name = String(userName || "").trim();
    if (!name || name === "Unknown creator" || name === temporaryGroup) {
      return null;
    }

    const url = new URL("https://www.wikidata.org/w/index.php");
    url.searchParams.set("title", "Special:Contributions");
    url.searchParams.set("target", name);
    url.searchParams.set("namespace", "0");
    url.searchParams.set("newOnly", "1");
    url.searchParams.set("limit", "500");
    return url.toString();
  }

  function compareGroups(left, right, sortMode) {
    const leftLabel = left.label;
    const rightLabel = right.label;
    if (sortMode === "lexical_asc") {
      return leftLabel.localeCompare(rightLabel, undefined, { sensitivity: "base" });
    }

    if (sortMode === "none_desc") {
      const difference = right.bucketCounts.get("NONE") - left.bucketCounts.get("NONE");
      return difference || leftLabel.localeCompare(rightLabel);
    }

    if (sortMode === "count_desc") {
      if (right.total !== left.total) return right.total - left.total;
      return leftLabel.localeCompare(rightLabel, undefined, { sensitivity: "base" });
    }

    if (sortMode === "strong_rate_asc") {
      for (const bucket of QUALITY_BUCKET_ORDER) {
        const difference = qualityShare(right, bucket) - qualityShare(left, bucket);
        if (difference) return difference;
      }
      if (left.total !== right.total) return left.total - right.total;
      return leftLabel.localeCompare(rightLabel, undefined, { sensitivity: "base" });
    }

    const leftTime = left.sortTime ? left.sortTime.getTime() : -Infinity;
    const rightTime = right.sortTime ? right.sortTime.getTime() : -Infinity;
    if (rightTime !== leftTime) return rightTime - leftTime;
    return leftLabel.localeCompare(rightLabel, undefined, { sensitivity: "base" });
  }

  const percent = new Intl.NumberFormat("en", { style: "percent", maximumFractionDigits: 1 });
  function formatShare(share) {
    return share < 0.001 ? "<0.1%" : percent.format(share);
  }


  let combinations;
  function renderOverview(summary) {
    const { counts, total, evaluatedCount, groupBy } = summary;
    const cards = qs("overview-cards");
    const bar = qs("overview-bar");
    const legend = qs("overview-legend");
    cards.innerHTML = "";
    bar.innerHTML = "";
    legend.innerHTML = "";

    combinations ??= reportCombinations.create(qs("overview-combinations"));
    combinations.update(name => counts[name], total);

    const cardsSummary = [
      ["Total", total],
      [state.cached ? "Classified" : "Evaluated", evaluatedCount],
      ["Granularity", groupBy.toUpperCase()],
      ["Deleted", counts.DELETED],
    ];
    for (const [label, value] of cardsSummary) {
      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="label">${label}</div><div class="value">${typeof value === "number" ? formatCount(value) : value}</div>`;
      cards.appendChild(card);
    }

    for (const bucket of BUCKET_ORDER) {
      const count = counts[bucket] || 0;
      if (!count) continue;
      const segment = document.createElement("span");
      segment.className = bucketClass(bucket);
      const share = count / total;
      const label = `${bucketLabel(bucket)} (${formatCount(count)}, ${formatShare(share)})`;
      segment.style.width = `${share * 100}%`;
      segment.title = label;
      bar.appendChild(segment);

      const legendItem = document.createElement("span");
      legendItem.innerHTML = `<span class="swatch ${bucketClass(bucket)}"></span>${label}`;
      legend.appendChild(legendItem);
    }
  }

  function createGroup(label, groupBy) {
    return {
      label,
      bucketCounts: new Map(),
      total: 0,
      sortTime: null,
      members: new Map(),
      groupBy,
    };
  }

  function updateGroupSortTime(group) {
    let latest = null;
    for (const member of group.members.values()) {
      if (member.sortTime && (!latest || member.sortTime.getTime() > latest.getTime())) {
        latest = member.sortTime;
      }
    }
    group.sortTime = latest;
  }

  function addGroupMember(group, qid, bucket, sortTime, count = 1) {
    if (qid) group.members.set(qid, { bucket, sortTime });
    group.bucketCounts.set(bucket, (group.bucketCounts.get(bucket) || 0) + count);
    group.total += count;
    if (sortTime && (!group.sortTime || sortTime.getTime() > group.sortTime.getTime())) {
      group.sortTime = sortTime;
    }
  }

  function updateGroupMember(group, qid, bucket, sortTime) {
    const previous = group.members.get(qid);
    if (!previous) {
      addGroupMember(group, qid, bucket, sortTime);
      return true;
    }
    if (previous.bucket !== bucket) {
      group.bucketCounts.set(previous.bucket, Math.max(0, (group.bucketCounts.get(previous.bucket) || 0) - 1));
      group.bucketCounts.set(bucket, (group.bucketCounts.get(bucket) || 0) + 1);
    }
    const previousSortTime = previous.sortTime ? previous.sortTime.getTime() : null;
    const nextSortTime = sortTime ? sortTime.getTime() : null;
    group.members.set(qid, { bucket, sortTime });
    if (previousSortTime !== nextSortTime) {
      const groupSortTime = group.sortTime ? group.sortTime.getTime() : null;
      if (nextSortTime != null && (groupSortTime == null || nextSortTime >= groupSortTime)) {
        group.sortTime = sortTime;
      } else if (previousSortTime === groupSortTime) {
        updateGroupSortTime(group);
      }
    }
    return previous.bucket !== bucket || previousSortTime !== nextSortTime;
  }

  function removeGroupMember(group, qid) {
    const previous = group.members.get(qid);
    if (!previous) return;
    const previousSortTime = previous.sortTime ? previous.sortTime.getTime() : null;
    const groupSortTime = group.sortTime ? group.sortTime.getTime() : null;
    group.members.delete(qid);
    group.bucketCounts.set(previous.bucket, Math.max(0, (group.bucketCounts.get(previous.bucket) || 0) - 1));
    group.total = Math.max(0, group.total - 1);
    if (previousSortTime === groupSortTime) updateGroupSortTime(group);
  }

  function collectDashboardData(items, params) {
    const groupBy = effectiveGroupBy(items, params);
    const sortMode = params.bucket_sort || DEFAULT_BUCKET_SORT;
    const minUserItems = parsePositiveInt(params.min_user_items);
    const counts = Object.fromEntries(BUCKET_ORDER.map((bucket) => [bucket, 0]));
    const groups = new Map();
    let evaluatedCount = 0;
    let total = 0;
    for (const item of items) {
      const evaluation = state.evaluations.get(item.qid) || null;
      const bucket = bucketOf(item, evaluation);
      const count = item.count ?? 1;
      total += count;
      if (state.cached ? bucket !== "UNKNOWN" : evaluation) evaluatedCount += count;
      counts[bucket] += count;
      const key = groupLabelForItem(item, evaluation, groupBy, params);
      if (!groups.has(key)) groups.set(key, createGroup(key, groupBy));
      const group = groups.get(key);
      const itemSortTime = groupSortTime(item, evaluation, groupBy);
      addGroupMember(group, item.qid, bucket, itemSortTime, count);
    }
    return {
      groupBy,
      sortMode,
      minUserItems,
      counts,
      evaluatedCount,
      total,
      groups,
      rows: new Map(),
      dirtyGroups: new Set(groups.keys()),
      overviewDirty: true,
      orderDirty: true,
    };
  }

  function groupIsVisible(group, dashboard) {
    if (dashboard.sortMode === "none_desc" && !group.bucketCounts.get("NONE")) return false;
    return dashboard.groupBy !== "user" || dashboard.minUserItems <= 0 || group.total >= dashboard.minUserItems;
  }

  function renderTimelineGroup(group, row) {
    row.replaceChildren();
    const key = document.createElement("div");
    key.className = group.groupBy === "user" ? "timeline-key user-key" : "timeline-key";
    if (group.groupBy === "user") {
      const link = contributionsUrlForUser(group.label);
      const label = document.createElement(link ? "a" : "span");
      label.className = "user-key-label";
      label.textContent = group.label;
      if (link) {
        label.href = link;
        label.target = "_blank";
        label.rel = "noopener noreferrer";
      }
      key.appendChild(label);
      if (link) {
        const report = document.createElement("a");
        const query = new URLSearchParams({ user: group.label, ...state.populationWindow });
        if (state.dashboard.sortMode === "none_desc") {
          query.set("classes", "NONE");
          report.textContent = formatCount(group.bucketCounts.get("NONE")) + " NONE";
        } else {
          report.innerHTML = '<img src="/static/user-report.svg" width="20" height="20" alt="">';
        }
        report.href = "/user?" + query;
        report.title = (query.has("classes") ? "NONE items for " : "User report for ") + group.label + " in this date range";
        report.setAttribute("aria-label", report.title);
        report.target = "_blank";
        report.rel = "noopener noreferrer";
        key.appendChild(report);
        globalThis.wikidataBlocks?.editor(key, group.label);
      }
    } else {
      key.appendChild(document.createTextNode(`${group.label} `));
    }
    const total = document.createElement("span");
    total.className = "timeline-total";
    total.textContent = formatCount(group.total);
    if (group.groupBy === "user") key.appendChild(document.createTextNode(" "));
    key.appendChild(total);
    row.appendChild(key);

    const bar = document.createElement("div");
    bar.className = "bar timeline-bar";
    for (const bucket of BUCKET_ORDER) {
      const count = group.bucketCounts.get(bucket) || 0;
      if (!count) continue;
      const segment = document.createElement("span");
      segment.className = bucketClass(bucket);
      const share = count / group.total;
      segment.style.width = `${share * 100}%`;
      segment.title = `${bucketLabel(bucket)}: ${formatCount(count)} (${formatShare(share)})`;
      bar.appendChild(segment);
    }
    row.appendChild(bar);
  }

  function paintDashboard() {
    dashboardPaintFrame = null;
    const dashboard = state.dashboard;
    if (!dashboard) return;
    if (dashboard.overviewDirty) {
      qs("population-count").textContent = `Population: ${formatCount(dashboard.total)}`;
      qs("evaluated-count").textContent = `${state.cached ? "Classified" : "Evaluated"}: ${formatCount(dashboard.evaluatedCount)}`;
      qs("updated-count").textContent = state.cached ? "" : `Updated: ${formatCount(state.evaluations.size)}`;
      renderOverview(dashboard);
      dashboard.overviewDirty = false;
    }

    const grid = qs("timeline-grid");
    for (const key of dashboard.dirtyGroups) {
      const group = dashboard.groups.get(key);
      if (!group || !groupIsVisible(group, dashboard)) continue;
      let row = dashboard.rows.get(key);
      if (!row) {
        row = document.createElement("div");
        row.className = "timeline-row";
        row.dataset.groupKey = key;
        dashboard.rows.set(key, row);
      }
      renderTimelineGroup(group, row);
    }
    dashboard.dirtyGroups.clear();

    if (dashboard.orderDirty) {
      const visibleGroups = Array.from(dashboard.groups.values())
        .filter((group) => groupIsVisible(group, dashboard))
        .sort((a, b) => compareGroups(a, b, dashboard.sortMode));
      const visibleKeys = new Set(visibleGroups.map((group) => group.label));
      for (const [key, row] of dashboard.rows) {
        if (!visibleKeys.has(key)) {
          row.remove();
          dashboard.rows.delete(key);
        }
      }
      for (const group of visibleGroups) {
        const row = dashboard.rows.get(group.label);
        if (row) grid.appendChild(row);
      }
      dashboard.orderDirty = false;
    }
  }

  function scheduleDashboardPaint() {
    if (dashboardPaintFrame != null) return;
    dashboardPaintFrame = window.requestAnimationFrame(paintDashboard);
  }

  function rebuildDashboard() {
    if (dashboardPaintFrame != null) {
      window.cancelAnimationFrame(dashboardPaintFrame);
      dashboardPaintFrame = null;
    }
    qs("timeline-grid").replaceChildren();
    state.dashboard = collectDashboardData(state.population, state.currentQuery || parseParams());
    paintDashboard();
  }

  function applyEvaluation(qid, payload) {
    const item = state.populationByQid.get(qid);
    if (!item) return;
    const previousEvaluation = state.evaluations.get(qid) || null;
    state.evaluations.set(qid, payload);
    const dashboard = state.dashboard;
    if (!dashboard) return;
    const previousBucket = bucketOf(item, previousEvaluation);
    const nextBucket = bucketOf(item, payload);
    const params = state.currentQuery || {};
    const previousGroupKey = groupLabelForItem(item, previousEvaluation, dashboard.groupBy, params);
    const nextGroupKey = groupLabelForItem(item, payload, dashboard.groupBy, params);
    const previousGroup = dashboard.groups.get(previousGroupKey);
    if (!previousGroup) return;

    if (!previousEvaluation) dashboard.evaluatedCount += 1;
    if (previousBucket !== nextBucket) {
      dashboard.counts[previousBucket] = Math.max(0, (dashboard.counts[previousBucket] || 0) - 1);
      dashboard.counts[nextBucket] = (dashboard.counts[nextBucket] || 0) + 1;
    }
    const previousSortTime = previousGroup.sortTime ? previousGroup.sortTime.getTime() : null;
    let nextGroup = previousGroup;
    let memberChanged = false;
    if (previousGroupKey !== nextGroupKey) {
      removeGroupMember(previousGroup, qid);
      if (!previousGroup.total) dashboard.groups.delete(previousGroupKey);
      if (!dashboard.groups.has(nextGroupKey)) {
        dashboard.groups.set(nextGroupKey, createGroup(nextGroupKey, dashboard.groupBy));
      }
      nextGroup = dashboard.groups.get(nextGroupKey);
      addGroupMember(nextGroup, qid, nextBucket, groupSortTime(item, payload, dashboard.groupBy));
      dashboard.dirtyGroups.add(previousGroupKey);
      dashboard.orderDirty = true;
      memberChanged = true;
    } else {
      memberChanged = updateGroupMember(
        nextGroup,
        qid,
        nextBucket,
        groupSortTime(item, payload, dashboard.groupBy),
      );
    }
    const nextSortTime = nextGroup.sortTime ? nextGroup.sortTime.getTime() : null;
    dashboard.overviewDirty = true;
    if (memberChanged) dashboard.dirtyGroups.add(nextGroupKey);
    if (
      ((dashboard.sortMode === "strong_rate_asc" || dashboard.sortMode === "none_desc") && previousBucket !== nextBucket) ||
      (dashboard.sortMode === "time_desc" && previousSortTime !== nextSortTime)
    ) {
      dashboard.orderDirty = true;
    }
  }

  function flushPendingEvaluations() {
    if (evaluationFlushTimer) {
      window.clearTimeout(evaluationFlushTimer);
      evaluationFlushTimer = null;
    }
    if (!pendingEvaluations.size) return;
    for (const [qid, payload] of pendingEvaluations) {
      applyEvaluation(qid, payload);
    }
    pendingEvaluations.clear();
    scheduleDashboardPaint();
  }

  function queueEvaluation(payload) {
    if (!payload || !payload.qid) return;
    pendingEvaluations.set(payload.qid, payload);
    if (evaluationFlushTimer) return;
    evaluationFlushTimer = window.setTimeout(
      flushPendingEvaluations,
      EVALUATION_COALESCE_INTERVAL_MS,
    );
  }

  function clearPendingEvaluations() {
    if (evaluationFlushTimer) {
      window.clearTimeout(evaluationFlushTimer);
      evaluationFlushTimer = null;
    }
    pendingEvaluations.clear();
  }

  function canReconnectStream(subscriptionId, generation) {
    return (
      generation === state.loadGeneration &&
      subscriptionId &&
      state.subscriptionId === subscriptionId &&
      document.visibilityState === "visible"
    );
  }

  function openEventStream(subscriptionId, generation = state.loadGeneration) {
    if (!subscriptionId) return;
    if (generation !== state.loadGeneration) return;
    clearReconnectTimer();
    if (state.eventSource) {
      state.eventSource.close();
      state.eventSource = null;
    }

    state.eventSource = new EventSource(`/api/pubsub/sessions/gadget/${subscriptionId}/events`);
    setConnectionState("connecting");
    state.eventSource.onopen = () => {
      if (generation !== state.loadGeneration) return;
      setConnectionState("live");
    };
    state.eventSource.onmessage = (event) => {
      if (generation !== state.loadGeneration) return;
      const data = JSON.parse(event.data);
      if (data.event === "keepalive") return;
      if (data.event === "primed") {
        console.debug("Creations stream primed:", data.qid_count);
        return;
      }
      if (data.event === "stream_end") {
        if (generation !== state.loadGeneration) return;
        flushPendingEvaluations();
        if (state.eventSource) {
          state.eventSource.close();
          state.eventSource = null;
        }
        scheduleReconnect(subscriptionId, generation);
        if (!canReconnectStream(subscriptionId, generation)) {
          setConnectionState("offline");
        }
        return;
      }
      if (!data.qid) return;
      setConnectionState("live");
      queueEvaluation(data);
    };
    state.eventSource.onerror = () => {
      if (generation !== state.loadGeneration) return;
      flushPendingEvaluations();
      if (state.eventSource) {
        state.eventSource.close();
        state.eventSource = null;
      }
      scheduleReconnect(subscriptionId, generation);
      if (!canReconnectStream(subscriptionId, generation)) {
        setConnectionState("offline");
      }
    };
  }

  async function deleteSubscription() {
    const subscriptionId = state.subscriptionId;
    if (!subscriptionId) return;

    state.subscriptionId = null;
    if (state.eventSource) {
      state.eventSource.close();
      state.eventSource = null;
    }
    clearReconnectTimer();
    setConnectionState("offline");

    try {
      await fetch(`/api/pubsub/sessions/gadget/${encodeURIComponent(subscriptionId)}`, {
        method: "DELETE",
        keepalive: true,
      });
    } catch (error) {
      console.debug("Creations subscription cleanup failed", error);
    }
  }

  async function subscribeToPopulation(items, generation = state.loadGeneration) {
    if (!items.length) return;
    if (generation !== state.loadGeneration) return;
    setConnectionState("connecting");

    const response = await fetch("/subscribe", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        qids: items.map((item) => item.qid),
        session_id: state.subscriptionId,
        wanted_fields: CREATIONS_WANTED_FIELDS,
      }),
    });
    if (!response.ok) {
      throw new Error(`subscribe failed: ${response.status}`);
    }
    if (generation !== state.loadGeneration) return;
    const payload = await response.json();
    if (generation !== state.loadGeneration) return;
    if (payload.subscription_id) {
      state.subscriptionId = payload.subscription_id;
      openEventStream(payload.subscription_id, generation);
    } else {
      setConnectionState("offline");
    }
  }

  async function fetchPopulationPage(query) {
    const response = await fetch(`/api/creations?${query.toString()}`);
    if (!response.ok) {
      const problem = await response.json().catch(() => null);
      if (typeof problem?.detail === "string" && problem.detail.trim()) {
        throw new Error(problem.detail);
      }
      throw new Error(`population request failed: ${response.status}`);
    }
    return response.json();
  }

  async function loadReport(params) {
    const generation = ++state.loadGeneration;
    clearPendingEvaluations();
    void deleteSubscription();
    const status = qs("status");
    status.textContent = "Loading population...";
    status.classList.remove("error");
    setConnectionState("loading");
    const windowParams = resolvePopulationWindow(params);
    const query = new URLSearchParams(windowParams);
    for (const creator of params.creators) query.append("creators", creator);
    if (!params.creators.length && Date.parse(windowParams.end) - Date.parse(windowParams.start) > 86400000) {
      query.set("summarize_large", "true");
    }
    try {
      let page = await fetchPopulationPage(query);
      if (generation !== state.loadGeneration) return;
      const cached = Array.isArray(page.summary);
      const items = cached ? page.summary : page.items;
      let processed = 0;
      while (page.next) {
        processed += page.summary.reduce((sum, row) => sum + row.count, 0);
        status.textContent = `Loading cached counts… ${formatCount(processed)} creations processed.`;
        query.set("start", page.next.start);
        query.set("first_qid", page.next.first_qid);
        page = await fetchPopulationPage(query);
        if (generation !== state.loadGeneration) return;
        items.push(...page.summary);
      }
      state.cached = cached;
      state.populationWindow = windowParams;
      state.population = items;
      state.populationByQid = cached ? new Map() : new Map(items.map(item => [item.qid, item]));
      state.evaluations = new Map();
      state.dashboard = null;
      setConnectionState(cached ? "cached" : "offline");
      if (!cached) await subscribeToPopulation(items, generation);
      if (generation !== state.loadGeneration) return;
      status.textContent = cached ? "Cached counts loaded. Reload to refresh." : "Report loaded.";
      rebuildDashboard();
    } catch (error) {
      if (generation !== state.loadGeneration) return;
      status.textContent = error instanceof Error ? error.message : "Failed to load report.";
      status.classList.add("error");
      setConnectionState("offline");
    }
  }

  function setupTeardownHandlers() {
    if (teardownHandlersInstalled) return;
    teardownHandlersInstalled = true;

    const cleanup = () => {
      clearPendingEvaluations();
      void deleteSubscription();
    };
    window.addEventListener("pagehide", cleanup);
    window.addEventListener("beforeunload", cleanup);
  }

  async function run() {
    setupTeardownHandlers();
    setConnectionState("loading");
    const form = qs("query-form");
    const connectionStatus = qs("connection-status");
    if (connectionStatus) {
      connectionStatus.addEventListener("click", () => {
        if (connectionStatus.dataset.state !== "offline") return;
        if (!state.subscriptionId) return;
        openEventStream(state.subscriptionId, state.loadGeneration);
      });
    }
    const displayControls = ["group_by", "bucket_sort", "min_user_items", "aggregate_temporary_users"];
    for (const id of displayControls) {
      const el = qs(id);
      if (!el) continue;
      el.addEventListener("change", () => {
        const current = state.currentQuery || parseParams();
        state.currentQuery = {
          ...current,
          ...readDisplayControls(),
        };
        updateUrl(state.currentQuery);
        rebuildDashboard();
      });
    }
    form.addEventListener("submit", async (event) => {
      event.preventDefault();
      const params = {
        ...readPopulationControls(),
        ...readDisplayControls(),
      };
      state.currentQuery = params;
      updateUrl(params);
      await loadReport(params);
    });

    const params = parseParams();
    state.currentQuery = params;
    syncControls(params);
    updateUrl(params);
    await loadReport(params);
  }

  run().catch((error) => {
    const status = qs("status");
    clearReconnectTimer();
    setConnectionState("offline");
    if (status) {
      status.textContent = error instanceof Error ? error.message : String(error);
      status.classList.add("error");
    }
    console.error(error);
  });
})();
