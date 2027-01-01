(() => {
  "use strict";
  const byId = id => document.getElementById(id);
  const params = new URLSearchParams(location.search);
  const user = (params.get("user") || "").trim().replaceAll("_", " ")
    .replace(/^./u, first => first.toUpperCase());
  const classes = ["DELETED", "REDIRECT", "EMPTY", "NONE", "PARTIAL-WEAK", "PARTIAL-STRONG", "WEAK", "STRONG", "NOT-AT-RISK", "UNKNOWN"];
  const reviewClasses = reportCombinations.groups["AT-RISK"];
  const selection = params.get("classes");
  const initial = selection === "all" ? classes : selection?.toUpperCase().split(/[ ,]+/) ?? reviewClasses;
  const needsReview = item => reviewClasses.includes(item.overall);
  const selected = new Set(classes.filter(name => initial.includes(name)));
  const buttons = new Map();
  const counts = new Map(classes.map(name => [name, 0]));
  const items = new Map();
  const ordered = [];
  // The API returns each scan in descending QID order.
  const groups = new Map(classes.map(name => [name, []]));
  // Both pending classes retain the same live-update eligibility.
  const pending = [];
  function groupItem(item) {
    groups.get(item.overall).push(item);
    if (item.overall === "UNKNOWN" || item.overall === "NOT-AT-RISK") pending.push(item);
  }
  let regroup = false;
  const pageSize = 100;
  let matchCount = 0;
  let offset = 0;
  let loading = Boolean(user);
  let error = "";

  byId("user").value = user;
  if (user) {
    const instructorReport = byId("instructor-report");
    instructorReport.href = "/creations/instructor?" + new URLSearchParams({ user });
    instructorReport.hidden = false;
    const contributions = byId("contributions");
    contributions.href = "https://www.wikidata.org/w/index.php?" + new URLSearchParams({
      title: "Special:Contributions", target: user, namespace: "0", newOnly: "1", limit: "500",
    });
    contributions.hidden = false;
    const talkPage = byId("user-talk");
    talkPage.href = "https://www.wikidata.org/w/index.php?" + new URLSearchParams({
      title: "User talk:" + user,
    });
    talkPage.textContent = "User talk:" + user;
    talkPage.hidden = false;
    globalThis.wikidataBlocks?.editor(document.querySelector("h1"), user);
  }
  const reportParams = { user };
  for (const key of ["start", "end"]) {
    const value = (params.get(key) || "").trim();
    byId(key).value = value;
    if (value) reportParams[key] = value;
  }
  function submitDates(start, end) {
    byId("start").value = start;
    byId("end").value = end;
    byId("user").form.requestSubmit();
  }
  byId("all-dates").onclick = () => submitDates("", "");
  byId("last-year").onclick = () => {
    const end = new Date(Date.now());
    const start = new Date(end);
    start.setUTCFullYear(end.getUTCFullYear() - 1);
    // February 29 rolls into March in a non-leap year. Use February 28.
    if (start.getUTCMonth() !== end.getUTCMonth()) start.setUTCDate(0);
    submitDates(start.toISOString(), end.toISOString());
  };
  const classStyle = name => "classification bucket-" + name.toLowerCase();
  for (const name of classes) {
    const button = document.createElement("button");
    button.className = classStyle(name);
    button.type = "button";
    button.textContent = name;
    if (name === "NOT-AT-RISK") button.title = "Positive notability evidence found. Final classification pending.";
    button.onclick = () => {
      if (!selected.delete(name)) selected.add(name);
      applyFilters();
    };
    byId("filters").append(button);
    buttons.set(name, button);
  }

  function selectClasses(names) {
    selected.clear();
    for (const name of names) selected.add(name);
    applyFilters();
  }

  byId("show-all").onclick = () => selectClasses(classes);
  const combinations = reportCombinations.create(byId("combinations"), selectClasses);

  function applyFilters() {
    byId("feedback").textContent = "";
    const active = classes.filter(name => selected.has(name));
    for (const [name, button] of buttons) button.ariaPressed = String(selected.has(name));
    combinations.markSelection(selected);
    byId("show-all").ariaPressed = String(active.length === classes.length);
    byId("classes").value = active.length === classes.length ? "all" : active.join(",");
    if (!user) return;
    const query = new URLSearchParams({ ...reportParams, classes: byId("classes").value });
    history.replaceState(null, "", "/user?" + query);
    offset = 0;
    refreshMatches();
  }

  function refreshMatches() {
    if (regroup) {
      for (const group of groups.values()) group.length = 0;
      pending.length = 0;
      for (const item of ordered) groupItem(item);
      regroup = false;
    }
    matchCount = 0;
    for (const name of selected) matchCount += groups.get(name).length;
    offset = Math.min(offset, Math.floor(Math.max(0, matchCount - 1) / pageSize) * pageSize);
    render();
  }

  function link(text, href) {
    const a = document.createElement("a");
    a.href = href;
    a.textContent = text;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    return a;
  }

  const relativeTime = new Intl.RelativeTimeFormat("en");
  const visibleAges = new Map();

  function formatAge(seconds) {
    if (seconds < 60) return "just now";
    const minutes = Math.round(seconds / 60);
    if (minutes < 60) return relativeTime.format(-minutes, "minute");
    const hours = Math.round(seconds / 3600);
    if (hours < 24) return relativeTime.format(-hours, "hour");
    const days = seconds / 86400;
    if (Math.round(days) < 30) return relativeTime.format(-Math.round(days), "day");
    const months = Math.round(days * 12 / 365.25);
    if (months < 12) return relativeTime.format(-months, "month");
    return relativeTime.format(-Math.round(days / 365.25 * 10) / 10, "year");
  }

  function updateAges() {
    const now = Date.now() / 1000;
    for (const [label, created] of visibleAges) label.textContent = " (" + formatAge(now - created) + ")";
  }

  const visibleItems = new Map();
  let terms = new Map();
  let termsTimer;

  function preferredLanguages() {
    const languages = new Set();
    for (const tag of navigator.languages || [navigator.language || "en"]) {
      const code = tag.toLowerCase();
      languages.add(code);
      languages.add(code.split("-")[0]);
    }
    // Use the Wikidata default after preferred languages, before implicit English.
    languages.add("mul");
    languages.add("en");
    return [...languages];
  }

  // Only clamped descriptions need a keyboard stop and a hover tooltip.
  const descriptionObserver = new ResizeObserver(entries => {
    for (const { target } of entries) {
      const clipped = target.scrollHeight > target.clientHeight;
      target.disabled = !clipped && target.ariaExpanded !== "true";
      target.title = clipped ? target.textContent : "";
    }
  });

  function showTerms(cell, entry) {
    if (!cell || !entry) return;
    for (const [tag, term] of [["strong", entry.label], ["button", entry.description]]) {
      if (!term) continue;
      const node = document.createElement(tag);
      node.lang = term.language;
      node.dir = "auto";
      node.textContent = term.value;
      if (tag === "button") {
        node.type = "button";
        node.className = "description";
        node.ariaExpanded = String(Boolean(entry.expanded));
        node.onclick = () => {
          entry.expanded = !entry.expanded;
          node.ariaExpanded = String(entry.expanded);
        };
        descriptionObserver.observe(node);
      }
      cell.append(node);
    }
  }

  async function loadTerms(ids, cache, languages) {
    // Reserve in-flight IDs across redraws, including live classification changes.
    for (const id of ids) cache.set(id, null);
    const query = new URLSearchParams({
      action: "wbgetentities", format: "json", origin: "*", props: "labels|descriptions",
      ids: ids.join("|"), languages: languages.join("|"),
    });
    try {
      const response = await fetch("https://www.wikidata.org/w/api.php?" + query, {
        credentials: "omit", referrerPolicy: "no-referrer", signal: AbortSignal.timeout(10000),
      });
      if (!response.ok) return;
      const { entities } = await response.json();
      if (!entities || cache !== terms) return;
      const pick = values => values?.[languages.find(code => values?.[code]?.value)];
      for (const id of ids) {
        const entity = entities[id];
        const entry = { label: pick(entity?.labels), description: pick(entity?.descriptions) };
        cache.set(id, entry);
        showTerms(visibleItems.get(id), entry);
      }
    } catch {
      // Keep the QID usable if Wikidata is unavailable.
    } finally {
      for (const id of ids) if (cache.get(id) === null) cache.delete(id);
    }
  }

  function requestTerms() {
    termsTimer = null;
    const ids = [...visibleItems.keys()].filter(id => !terms.has(id));
    const languages = preferredLanguages();
    for (let i = 0; i < ids.length; i += 50) {
      loadTerms(ids.slice(i, i + 50), terms, languages);
    }
  }

  window.addEventListener("languagechange", () => {
    terms = new Map();
    render();
  });

  let badgeCells = new Map();
  // A reused cell keeps its request token while loading and after success.
  const badgeRequests = new WeakMap();
  let badgeTimer;

  function scheduleBadges() {
    if (!active || !badgeCells.size || badgeTimer != null) return;
    badgeTimer = setTimeout(async () => {
      badgeTimer = null;
      const cells = new Map();
      const token = {};
      for (const [qid, cell] of badgeCells) {
        if (badgeRequests.has(cell)) continue;
        cells.set(qid, cell);
        badgeRequests.set(cell, token);
      }
      if (!cells.size) return;
      try {
        const response = await fetch("/api/user/badges?qids=" + [...cells.keys()].join(","), {
          signal: AbortSignal.timeout(10000),
        });
        if (!response.ok) throw new Error("Badge request failed");
        const badges = await response.json();
        if (!active) return;
        for (const [qid, cell] of cells) {
          if (badgeCells.get(qid) !== cell || badgeRequests.get(cell) !== token) continue;
          cell.innerHTML = badges[qid] || "";
        }
      } catch {
        for (const cell of cells.values()) {
          if (badgeRequests.get(cell) === token) badgeRequests.delete(cell);
        }
      }
    }, 250);
  }

  function render() {
    const previousBadges = badgeCells;
    badgeCells = new Map();
    descriptionObserver.disconnect();
    visibleItems.clear();
    const rows = byId("rows");
    visibleAges.clear();
    rows.replaceChildren();
    const page = [];
    let skip = offset;
    for (const name of classes) {
      if (!selected.has(name)) continue;
      const group = groups.get(name);
      if (skip >= group.length) {
        skip -= group.length;
        continue;
      }
      page.push(...group.slice(skip, skip + pageSize - page.length));
      if (page.length === pageSize) break;
      skip = 0;
    }
    const copyItems = byId("copy-items");
    copyItems.disabled = !page.length;
    copyItems.onclick = () => copy(
      page.map(item => "{{Q|" + item.qid + "}}").join(", "),
      page.length === 1 ? "1 item copied" : formatCount(page.length) + " items copied",
      "Copy this wikitext list"
    );
    for (const item of page) {
      const row = rows.insertRow();
      if (needsReview(item)) row.className = "review";
      const cell = row.insertCell();
      cell.className = "item";
      cell.append(link(item.qid, "https://www.wikidata.org/wiki/" + item.qid));
      visibleItems.set(item.qid, cell);
      showTerms(cell, terms.get(item.qid));
      const classification = row.insertCell();
      classification.className = classStyle(item.overall);
      const badge = previousBadges.get(item.qid) || document.createElement("span");
      badge.className = "badge";
      badgeCells.set(item.qid, badge);
      classification.append(badge, item.overall);
      const freshness = row.insertCell();
      freshness.className = "freshness";
      if (item.stale) {
        freshness.title = "Content evaluation may be out of date.";
        freshness.innerHTML = `<svg width="18" height="18" viewBox="0 0 20 20" role="img"
          aria-label="Stale content evaluation" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round">
          <circle cx="10" cy="10" r="8"/><path d="M10 5v5l3 2"/>
        </svg>`;
      }
      const created = row.insertCell();
      created.className = "created";
      if (item.created == null) {
        created.textContent = "—";
      } else {
        created.textContent = new Date(item.created * 1000).toISOString().slice(0, 19) + "Z";
        const age = document.createElement("small");
        created.append(age);
        visibleAges.set(age, item.created);
      }
      row.insertCell().append(link("Item report", "/?qid=" + item.qid));
    }
    scheduleBadges();
    if (page.length && !termsTimer) termsTimer = setTimeout(requestTerms, 200);
    updateSummary();
    if (!scanning) scheduleSubscription();
  }

  const percent = new Intl.NumberFormat("en", { style: "percent", maximumFractionDigits: 1 });
  function canShowShares() {
    return items.size > 0 && !loading && !error;
  }

  function countWithShare(count) {
    if (!canShowShares()) return formatCount(count);
    const share = count / items.size;
    return formatCount(count) + " (" + (count && share < 0.001 ? "<0.1%" : percent.format(share)) + ")";
  }

  function updateSummary() {
    updateAges();
    const bar = byId("overview-bar");
    bar.hidden = !canShowShares();
    bar.replaceChildren();
    for (const name of bar.hidden ? [] : classes) {
      const count = counts.get(name);
      if (!count) continue;
      const segment = document.createElement("span");
      segment.className = "bucket-" + name.toLowerCase();
      segment.style.width = (count / items.size * 100) + "%";
      segment.title = name + ": " + countWithShare(count);
      bar.append(segment);
    }
    for (const [name, button] of buttons) button.textContent = name + " " + countWithShare(counts.get(name));
    combinations.update(name => counts.get(name), canShowShares() ? items.size : 0);
    byId("results").hidden = !matchCount;
    byId("prev").disabled = !offset;
    byId("next").disabled = offset + pageSize >= matchCount;
    byId("range").textContent = formatCount(offset + 1) + "–" + formatCount(Math.min(offset + pageSize, matchCount))
      + " of " + formatCount(matchCount);
    updateStatus();
  }

  function updateStatus() {
    const total = formatCount(items.size) + (items.size === 1 ? " creation" : " creations");
    byId("status").textContent = user + " · " + (loading ? "Loading… " + total + " loaded so far"
      : error ? (items.size ? "Report incomplete · " + total + " loaded · " : "") + error
      : total + " · " + countWithShare(matchCount) + " matching filters");
  }

  // Keep the lower bound fixed until every page in this scan has arrived.
  let after = 0;
  let before = 0;
  let newest = 0;
  let scanOffset = 0;
  let pollTimer;
  const pollInterval = 60000;
  const initialRetryDelay = 5000;
  let retryDelay = initialRetryDelay;
  let scanning = false;
  let subscriptionId;
  let stream;
  let subscribed = new Set();
  let subscribing = false;
  let retryTimer;
  let reconnectDelay = 3000;
  let refreshTimer;
  let active = true;
  const connection = byId("connection");

  const pendingLimit = 500;
  let pendingAfter = 0;
  let nextPendingAfter = null;

  function interest() {
    // Find the first QID above the cursor, even if earlier items have resolved.
    let low = 0;
    let high = pending.length;
    while (low < high) {
      const mid = Math.floor((low + high) / 2);
      if (Number(pending[mid].qid.slice(1)) > pendingAfter) low = mid + 1;
      else high = mid;
    }
    const qids = new Set();
    let index = low;
    while (qids.size < Math.min(pendingLimit, pending.length)) {
      if (!index) index = pending.length;
      qids.add(pending[--index].qid);
    }
    const cursor = pending.length > pendingLimit ? Number(pending[index].qid.slice(1)) : 0;
    for (const qid of visibleItems.keys()) qids.add(qid);
    return { qids, cursor };
  }

  function scheduleSubscription() {
    if (!active || loading || retryTimer || !items.size) return;
    // Coalesce classification changes without postponing refill indefinitely.
    retryTimer = setTimeout(subscribe, 3000);
  }

  function closeStream() {
    if (stream) stream.onmessage = stream.onerror = null;
    stream?.close();
    stream = null;
    subscribed.clear();
  }

  function reconnect() {
    closeStream();
    connection.textContent = "Live updates paused. Retrying…";
    clearTimeout(retryTimer);
    if (active) retryTimer = setTimeout(subscribe, reconnectDelay);
    reconnectDelay = Math.min(pollInterval, reconnectDelay * 2);
  }

  function receive(event, cursor) {
    const data = JSON.parse(event.data);
    if (data.event === "primed") {
      if (!data.qid_count) return reconnect();
      nextPendingAfter = cursor;
      reconnectDelay = 3000;
      connection.textContent = "Live updates for " + formatCount(data.qid_count) + " creations (visible items and a rotating batch of up to 500 pending classifications).";
      return;
    }
    if (data.event === "stream_end") return reconnect();
    const item = items.get(data.qid);
    const overall = data.overall?.toUpperCase();
    if (!item || !buttons.has(overall)) return;
    if (item.overall === overall && item.stale === data.content_stale) return;
    counts.set(item.overall, counts.get(item.overall) - 1);
    counts.set(overall, counts.get(overall) + 1);
    badgeRequests.delete(badgeCells.get(item.qid));
    if (item.overall !== overall) {
      badgeCells.delete(item.qid);
      regroup = true;
    }
    item.overall = overall;
    item.stale = data.content_stale;
    if (!refreshTimer) {
      refreshTimer = setTimeout(() => {
        refreshTimer = null;
        refreshMatches();
      }, 150);
    }
  }

  async function subscribe() {
    retryTimer = null;
    if (!active || loading || !items.size) return;
    if (subscribing) return scheduleSubscription();
    const { qids, cursor } = interest();
    if (stream && qids.size === subscribed.size && [...qids].every(qid => subscribed.has(qid))) return;
    closeStream();
    if (!qids.size) {
      connection.textContent = "No visible or pending creations to monitor.";
      return;
    }
    subscribing = true;
    connection.textContent = "Connecting to live updates…";
    try {
      const response = await fetch("/subscribe", {
        method: "POST",
        signal: AbortSignal.timeout(15000),
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          session_id: subscriptionId,
          qids: [...qids],
          wanted_fields: ["overall", "content_stale"],
        }),
      });
      if (!response.ok) throw new Error("Subscription failed");
      const { subscription_id: id } = await response.json();
      if (!id) throw new Error("Missing subscription ID");
      if (!active || stream) return;
      subscriptionId = id;
      stream = new EventSource("/api/pubsub/sessions/gadget/" + encodeURIComponent(id) + "/events");
      subscribed = qids;
      stream.onmessage = event => receive(event, cursor);
      stream.onerror = reconnect;
    } catch {
      reconnect();
    } finally {
      subscribing = false;
    }
  }

  window.addEventListener("pagehide", () => {
    active = false;
    clearTimeout(badgeTimer);
    badgeTimer = null;
    clearTimeout(retryTimer);
    retryTimer = null;
    clearTimeout(pollTimer);
    closeStream();
  });
  window.addEventListener("pageshow", event => {
    if (event.persisted) {
      active = true;
      void load();
    }
  });

  async function load() {
    if (scanning || !active) return;
    scanning = true;
    const oldSize = items.size;
    let delay = pollInterval;
    let transient = false;
    for (const cell of badgeCells.values()) badgeRequests.delete(cell);
    if (error) loading = true;
    try {
      do {
        transient = true;
        const response = await fetch("/api/user?" + new URLSearchParams({ ...reportParams, after, before, compact: 1 }));
        if (!response.ok) {
          transient = [502, 503, 504].includes(response.status);
          const body = await response.json().catch(() => null);
          if (response.status === 404 && !items.size && body?.detail) {
            loading = false;
            error = body.detail + " Check the username or try again later.";
            delay = null;
            return;
          }
          const reason = body?.detail || (transient ? "Service temporarily unavailable" : "Request failed");
          throw new Error(reason + " (HTTP " + response.status + ")");
        }
        const data = await response.json().catch(() => null);
        if (!Array.isArray(data?.rows)) throw new Error("Invalid report response");
        transient = false;
        retryDelay = initialRetryDelay;
        const batch = [];
        for (const [qid, overall, created, stale] of data.rows) {
          newest = Math.max(newest, Number(qid.slice(1)));
          if (items.has(qid)) continue;
          const item = { qid, overall: overall.toUpperCase(), created, stale };
          items.set(item.qid, item);
          if (after) {
            batch.push(item);
          } else {
            ordered.push(item);
            groupItem(item);
          }
          counts.set(item.overall, counts.get(item.overall) + 1);
        }
        // Insert poll pages ahead of previous scans, preserving descending order.
        if (batch.length) {
          ordered.splice(scanOffset, 0, ...batch);
          scanOffset += batch.length;
          regroup = true;
        }
        if (data.next == null) {
          scanOffset = 0;
          after = newest;
          before = 0;
          loading = false;
          error = "";
          break;
        }
        loading = true;
        refreshMatches();
        before = data.next;
      } while (active);
    } catch (e) {
      loading = false;
      if (transient) {
        delay = retryDelay;
        retryDelay = Math.min(pollInterval, retryDelay * 2);
      }
      error = (e.message || "Request failed") + " · Retrying in " + delay / 1000 + " seconds";
    } finally {
      if (items.size !== oldSize) {
        refreshMatches();
      } else {
        scheduleBadges();
        updateSummary();
      }
      scanning = false;
      if (active && delay !== null) {
        // Advance once per successful poll, only after the server accepted a batch.
        if (!error && !loading && nextPendingAfter !== null) {
          pendingAfter = nextPendingAfter;
          nextPendingAfter = null;
        }
        pollTimer = setTimeout(load, delay);
        if (!retryTimer) await subscribe();
      }
    }
  }

  byId("prev").onclick = () => { offset -= pageSize; render(); };
  byId("next").onclick = () => { offset += pageSize; render(); };
  async function copy(text, feedback = "Link copied", prompt = "Copy this report link") {
    try {
      await navigator.clipboard.writeText(text);
      byId("feedback").textContent = feedback;
    } catch {
      window.prompt(prompt, text);
    }
  }
  byId("share").onclick = () => copy(location.href);
  byId("talk").onclick = () => {
    const query = new URLSearchParams(reportParams);
    // Keep user-supplied text literal inside the wikitext link label.
    const name = user.replace(/[&<>\[\]{}|'~\r\n]/g, char => "&#" + char.charCodeAt(0) + ";");
    return copy("[" + location.origin + "/user?" + query + " Wikidata items created by " + name + " (EMPTY + NONE)]");
  };
  applyFilters();
  if (user) {
    byId("share").disabled = false;
    byId("talk").textContent = "Copy talk page link for " + user + " (EMPTY + NONE)";
    byId("talk").disabled = false;
    void load();
  }
})();
