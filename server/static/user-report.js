(() => {
  "use strict";
  const byId = id => document.getElementById(id);
  const params = new URLSearchParams(location.search);
  const user = (params.get("user") || "").trim().replaceAll("_", " ")
    .replace(/^./u, first => first.toUpperCase());
  const classes = ["DELETED", "REDIRECT", "EMPTY", "NONE", "PARTIAL-WEAK", "PARTIAL-STRONG", "WEAK", "STRONG", "UNKNOWN"];
  const reviewClasses = ["EMPTY", "NONE"];
  const selection = params.get("classes");
  const initial = selection === "all" ? classes : selection?.toUpperCase().split(/[ ,]+/) ?? reviewClasses;
  const needsReview = item => reviewClasses.includes(item.overall);
  const selected = new Set(classes.filter(name => initial.includes(name)));
  const buttons = new Map();
  const counts = new Map(classes.map(name => [name, 0]));
  const items = new Map();
  // The API scans ascending QIDs. Append each batch and read each class backwards.
  const groups = new Map(classes.map(name => [name, []]));
  let regroup = false;
  const pageSize = 100;
  let matchCount = 0;
  let offset = 0;
  let loading = Boolean(user);
  let error = "";

  byId("user").value = user;
  if (user) {
    const contributions = byId("contributions");
    contributions.href = "https://www.wikidata.org/w/index.php?" + new URLSearchParams({
      title: "Special:Contributions", target: user, namespace: "0", newOnly: "1", limit: "500",
    });
    contributions.hidden = false;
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
  byId("show-review").onclick = () => selectClasses(reviewClasses);

  function applyFilters() {
    byId("feedback").textContent = "";
    const active = classes.filter(name => selected.has(name));
    for (const [name, button] of buttons) button.ariaPressed = String(selected.has(name));
    byId("show-review").ariaPressed = String(active.join(",") === reviewClasses.join(","));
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
      for (const item of items.values()) groups.get(item.overall).push(item);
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

  function showTerms(cell, entry) {
    if (!cell || !entry) return;
    for (const [tag, term] of [["strong", entry.label], ["small", entry.description]]) {
      if (!term) continue;
      const node = document.createElement(tag);
      node.lang = term.language;
      node.dir = "auto";
      node.textContent = term.value;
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

  function render() {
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
      const end = group.length - skip;
      page.push(...group.slice(Math.max(0, end - (pageSize - page.length)), end).reverse());
      if (page.length === pageSize) break;
      skip = 0;
    }
    const copyItems = byId("copy-items");
    copyItems.disabled = !page.length;
    copyItems.onclick = () => copy(
      page.map(item => "{{Q|" + item.qid + "}}").join(", "),
      page.length === 1 ? "1 item copied" : page.length + " items copied",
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
      classification.textContent = item.overall;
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
    if (page.length && !termsTimer) termsTimer = setTimeout(requestTerms, 200);
    updateSummary();
  }

  const percent = new Intl.NumberFormat("en", { style: "percent", maximumFractionDigits: 1 });
  function canShowShares() {
    return items.size > 0 && !loading && !error;
  }

  function countWithShare(count) {
    if (!canShowShares()) return String(count);
    const share = count / items.size;
    return count + " (" + (count && share < 0.001 ? "<0.1%" : percent.format(share)) + ")";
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
    byId("results").hidden = !matchCount;
    byId("prev").disabled = !offset;
    byId("next").disabled = offset + pageSize >= matchCount;
    byId("range").textContent = (offset + 1) + "–" + Math.min(offset + pageSize, matchCount) + " of " + matchCount;
    updateStatus();
  }

  function updateStatus() {
    const total = items.size + (items.size === 1 ? " creation" : " creations");
    byId("status").textContent = user + " · " + (loading ? "Loading… " + total + " loaded so far"
      : error ? "Report incomplete · " + total + " loaded · " + error
      : total + " · " + countWithShare(matchCount) + " matching filters");
  }

  let after = 0;
  let pollTimer;
  let scanning = false;
  let subscriptionId;
  let stream;
  let retryTimer;
  let refreshTimer;
  let active = true;
  const connection = byId("connection");

  function reconnect() {
    stream?.close();
    stream = null;
    connection.textContent = "Live updates paused. Retrying…";
    clearTimeout(retryTimer);
    if (active) retryTimer = setTimeout(subscribe, 3000);
  }

  function receive(event) {
    const data = JSON.parse(event.data);
    if (data.event === "primed") {
      if (!data.qid_count) return reconnect();
      connection.textContent = "Live updates for " + data.qid_count + " creations, including hidden classes.";
      return;
    }
    if (data.event === "stream_end") return reconnect();
    const item = items.get(data.qid);
    const overall = data.overall?.toUpperCase();
    if (!item || !buttons.has(overall)) return;
    if (item.overall === overall && item.stale === data.content_stale) return;
    counts.set(item.overall, counts.get(item.overall) - 1);
    counts.set(overall, counts.get(overall) + 1);
    if (item.overall !== overall) regroup = true;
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
    if (!active || loading || !items.size) return;
    connection.textContent = "Connecting to live updates…";
    try {
      const response = await fetch("/subscribe", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          session_id: subscriptionId,
          qids: Array.from(items.keys()),
          wanted_fields: ["overall", "content_stale", "content_last_revid"],
          change_fields: ["overall", "content_stale"],
        }),
      });
      if (!response.ok) throw new Error("Subscription failed");
      const { subscription_id: id } = await response.json();
      if (!id) throw new Error("Missing subscription ID");
      if (!active || stream) return;
      subscriptionId = id;
      stream = new EventSource("/api/pubsub/sessions/gadget/" + encodeURIComponent(id) + "/events");
      stream.onmessage = receive;
      stream.onerror = reconnect;
    } catch {
      reconnect();
    }
  }

  window.addEventListener("pagehide", () => {
    active = false;
    clearTimeout(retryTimer);
    clearTimeout(pollTimer);
    stream?.close();
    stream = null;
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
    if (error) loading = true;
    try {
      do {
        const response = await fetch("/api/user?" + new URLSearchParams({ ...reportParams, after, compact: 1 }));
        const data = await response.json();
        if (!response.ok) throw new Error(data.detail || "Request failed");
        for (const [qid, overall, created, stale] of data.rows) {
          after = qid.slice(1);
          if (items.has(qid)) continue;
          const item = { qid, overall: overall.toUpperCase(), created, stale };
          items.set(item.qid, item);
          groups.get(item.overall).push(item);
          counts.set(item.overall, counts.get(item.overall) + 1);
        }
        if (data.next == null) {
          loading = false;
          error = "";
          break;
        }
        loading = true;
        refreshMatches();
        after = data.next;
      } while (active);
    } catch (e) {
      loading = false;
      error = e.message || "Request failed";
    } finally {
      scanning = false;
      if (items.size !== oldSize) {
        refreshMatches();
        stream?.close();
        stream = null;
      } else {
        updateSummary();
      }
      if (active) {
        pollTimer = setTimeout(load, 60000);
        if (!stream) {
          clearTimeout(retryTimer);
          await subscribe();
        }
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
