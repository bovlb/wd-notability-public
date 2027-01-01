(function () {
  "use strict";

  const form = document.getElementById("event-form");
  const urlInput = document.getElementById("event-url");
  const resolveButton = document.getElementById("resolve-button");
  const reportButton = document.getElementById("report-button");
  const status = document.getElementById("status");
  const sourceLink = document.getElementById("source-link");
  const eventPanel = document.getElementById("event-panel");
  const eventMeta = document.getElementById("event-meta");
  const userList = document.getElementById("user-list");
  let eventData = null;

  function dashboardUrl(value) {
    const input = String(value || "").trim().replaceAll("\\_", "_");
    if (!input) return null;
    try {
      const parsed = new URL(input);
      if (parsed.protocol === "https:" && parsed.hostname === "outreachdashboard.wmflabs.org") {
        return parsed.href;
      }
    } catch (_error) {
      // Try the composite school/title form below.
    }
    const parts = input.replace(/^\/+|\/+$/g, "").split("/", 2);
    if (parts.length !== 2 || !parts[0] || !parts[1] || input.includes("://")) return null;
    return `https://outreachdashboard.wmflabs.org/courses/${encodeURIComponent(parts[0])}/${encodeURIComponent(parts[1])}`;
  }

  function showSourceLink(value) {
    sourceLink.innerHTML = "";
    const href = dashboardUrl(value);
    if (!href) {
      sourceLink.classList.add("hidden");
      return;
    }
    const link = document.createElement("a");
    link.href = href;
    link.textContent = "Open this event in the Outreach Dashboard";
    link.target = "_blank";
    link.rel = "noreferrer";
    sourceLink.appendChild(link);
    sourceLink.classList.remove("hidden");
  }

  function text(value) {
    return String(value == null ? "" : value);
  }

  function addUsernames(target, usernames, role) {
    for (const username of usernames || []) {
      const existing = target.get(username) || [];
      existing.push(role);
      target.set(username, existing);
    }
  }

  function renderEvent(data) {
    // Outreach sometimes supplies the same instant at both ends of a one-day event.
    if (data.start && data.end && Date.parse(data.start) === Date.parse(data.end)) {
      data = { ...data, end: new Date(Date.parse(data.start) + 86400000).toISOString() };
    }
    eventData = data;
    eventMeta.innerHTML = "";
    const title = document.createElement("strong");
    title.textContent = text(data.title);
    eventMeta.appendChild(title);
    const source = document.createElement("a");
    source.href = data.source_url;
    source.textContent = data.source_url;
    source.target = "_blank";
    source.rel = "noreferrer";
    eventMeta.appendChild(source);
    const dates = document.createElement("span");
    dates.textContent = `${text(data.start)} to ${text(data.end)}`;
    eventMeta.appendChild(dates);

    const users = new Map();
    addUsernames(users, data.participants, "participant");
    addUsernames(users, data.facilitators, "facilitator");
    userList.innerHTML = "";
    for (const [username, roles] of Array.from(users.entries()).sort(([a], [b]) => a.localeCompare(b))) {
      const label = document.createElement("label");
      const checkbox = document.createElement("input");
      checkbox.type = "checkbox";
      checkbox.value = username;
      checkbox.checked = true;
      label.append(checkbox, document.createTextNode(`${username} (${roles.join(", ")})`));
      const report = document.createElement("a");
      const query = new URLSearchParams({ user: username });
      if (data.start) query.set("start", data.start);
      if (data.end) query.set("end", data.end);
      report.href = "/user?" + query;
      report.innerHTML = '<img src="/static/user-report.svg" width="20" height="20" alt="">';
      report.title = "User report for " + username + " for this event";
      report.setAttribute("aria-label", report.title);
      report.target = "_blank";
      report.rel = "noopener noreferrer";
      const row = document.createElement("div");
      row.append(label, report);
      globalThis.wikidataBlocks?.editor(row, username);
      userList.appendChild(row);
    }
    eventPanel.classList.remove("hidden");
  }

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    eventPanel.classList.add("hidden");
    status.className = "hint";
    status.textContent = "Resolving event...";
    showSourceLink(urlInput.value);
    resolveButton.disabled = true;
    try {
      const query = new URLSearchParams({ url: urlInput.value.trim() });
      const response = await fetch(`/api/outreach/event?${query}`);
      const payload = await response.json();
      if (!response.ok) throw new Error(payload.detail || "Could not resolve the event.");
      renderEvent(payload);
      status.textContent = "Event resolved. Review the editors before opening the report.";
    } catch (error) {
      status.className = "error";
      status.textContent = error instanceof Error ? error.message : "Could not resolve the event.";
    } finally {
      resolveButton.disabled = false;
    }
  });

  const course = new URLSearchParams(window.location.search).get("url");
  if (course) {
    urlInput.value = course;
    form.requestSubmit();
  }

  reportButton.addEventListener("click", () => {
    if (!eventData) return;
    const selected = Array.from(userList.querySelectorAll("input:checked"), (input) => input.value);
    if (!selected.length) {
      status.className = "error";
      status.textContent = "Select at least one editor.";
      return;
    }
    const query = new URLSearchParams();
    if (eventData.start) query.set("start", eventData.start);
    if (eventData.end) query.set("end", eventData.end);
    query.set("group_by", "user");
    query.set("bucket_sort", "strong_rate_asc");
    query.set("event_url", eventData.source_url);
    for (const username of selected) query.append("creator", username);
    window.location.href = `/creations?${query}`;
  });
})();
