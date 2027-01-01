(() => {
  "use strict";
  const id = name => document.getElementById(name);
  const colors = {
    deleted: "#262626", redirect: "#9250ad", empty: "#fff", none: "#cb3548",
    "partial-weak": "#df7535", "partial-strong": "#269d93", weak: "#e1aa35",
    strong: "#298246", "not-at-risk": "#36c", unknown: "#8994a3",
  };
  const classes = Object.keys(colors);
  const shareFormat = new Intl.NumberFormat("en", { style: "percent", maximumFractionDigits: 1 });
  const fmt = n => n.toLocaleString("en");
  const selected = new Set(classes);

  function display({months, started, finished, undated, first, refreshed}) {
    const status = id("status");
    status.textContent = "Monthly summaries refreshed from " + started.slice(0, 16) + " to " + finished.slice(0, 16)
      + " UTC · " + fmt(undated) + " undated creations excluded.";
    if (!first) {
      status.textContent += " No dated creations recorded.";
      return;
    }
    const monthly = [];
    const years = new Map();
    const grand = {};
    const date = new Date(first + "-01T00:00:00Z");
    while (date.toISOString().slice(0, 7) <= finished.slice(0, 7)) {
      const month = date.toISOString().slice(0, 7);
      const counts = months[month] || {};
      monthly.push([month, counts]);
      const year = month.slice(0, 4);
      if (!years.has(year)) years.set(year, {});
      const annual = years.get(year);
      for (const [name, count] of Object.entries(counts)) {
        annual[name] = (annual[name] || 0) + count;
        grand[name] = (grand[name] || 0) + count;
      }
      date.setUTCMonth(date.getUTCMonth() + 1);
    }
    const pending = monthly.filter(([month]) => !refreshed[month]).length;
    if (pending) status.textContent += " Partial totals · " + pending + " months awaiting first refresh.";
    const filters = new Map();
    for (const name of classes) {
      const button = document.createElement("button");
      const swatch = document.createElement("i");
      swatch.style.background = colors[name];
      button.append(swatch, name.toUpperCase());
      button.onclick = () => {
        if (selected.has(name)) selected.delete(name);
        else selected.add(name);
        render();
      };
      filters.set(name, button);
      id("filters").append(button);
    }
    function choose(names) {
      selected.clear();
      for (const name of names) selected.add(name);
      render();
    }
    id("all").onclick = () => choose(classes);
    id("review").onclick = () => choose(["empty", "none"]);
    id("share").onchange = render;
    id("history").hidden = false;

    const groups = {month: monthly, year: [...years], total: [["Grand total", grand]]};
    let period = "month";
    let series = monthly;
    let active = series.length - 1;
    id("period").onchange = () => {
      period = id("period").value;
      series = groups[period];
      active = series.length - 1;
      render();
    };
    function render() {
      const names = classes.filter(name => selected.has(name));
      for (const [name, button] of filters) button.setAttribute("aria-pressed", String(selected.has(name)));
      const totals = series.map(([, counts]) => names.reduce((sum, key) => sum + (counts[key] || 0), 0));
      const max = Math.max(1, ...totals);
      const percent = id("share").checked;
      const sum = totals.reduce((a, b) => a + b, 0);
      const range = period === "total" ? "Grand total" : fmt(series.length) + " " + period + (series.length === 1 ? "" : "s");
      id("total").textContent = fmt(sum) + " creations · " + range;
      const plot = id("plot");
      plot.setAttribute("data-period", period);
      for (const key of ["plot", "scale", "head", "rows", "foot"]) id(key).replaceChildren();
      for (let step = 4; step >= 0; step--) {
        const tick = document.createElement("span");
        tick.textContent = percent ? step * 25 + "%" : fmt(max * step / 4);
        id("scale").append(tick);
      }
      const header = id("head").insertRow();
      for (const title of [period === "total" ? "Period" : period, "Total", ...names]) {
        const cell = document.createElement("th");
        cell.textContent = title.toUpperCase();
        header.append(cell);
      }
      if (period !== "total") {
        const footer = id("foot").insertRow();
        footer.insertCell().textContent = "Grand total";
        footer.insertCell().textContent = fmt(sum);
        for (const name of names) footer.insertCell().textContent = fmt(grand[name] || 0);
      }
      if (period === "month") {
        const stamp = document.createElement("th");
        stamp.textContent = "Refreshed (UTC)";
        header.append(stamp);
        id("foot").children[0].insertCell();
      }
      const stride = Math.max(1, Math.ceil(series.length / 180));
      series.forEach(([label, counts], index) => {
        const total = totals[index];
        const bar = document.createElement("button");
        const row = id("rows").insertRow();
        row.insertCell().textContent = label;
        row.insertCell().textContent = fmt(total);
        const labels = [label, fmt(total) + " total"];
        for (const name of names) {
          const count = counts[name] || 0;
          const cell = row.insertCell();
          if (period === "month" && name === "none" && count) {
            const end = new Date(label + "-01T00:00:00Z");
            end.setUTCMonth(end.getUTCMonth() + 1);
            const link = document.createElement("a");
            link.href = "/creations?start=" + label + "-01&end=" + end.toISOString().slice(0, 10)
              + "&group_by=user&bucket_sort=none_desc";
            link.textContent = fmt(count);
            link.title = "Show NONE items by creator for " + label;
            cell.append(link);
          } else {
            cell.textContent = fmt(count);
          }
          if (!count) continue;
          const part = document.createElement("span");
          part.className = name;
          part.style.height = (100 * count / (percent ? total : max)) + "%";
          part.style.background = colors[name];
          bar.append(part);
          const share = count / total;
          labels.push(`${name.toUpperCase()} ${fmt(count)} (${share < 0.001 ? "<0.1%" : shareFormat.format(share)})`);
        }
        if (period === "month") {
          const stamp = refreshed[label]?.slice(0, 16) || "Pending";
          row.insertCell().textContent = stamp;
          labels.push(stamp === "Pending" ? stamp : "Refreshed " + stamp + " UTC");
          if (stamp === "Pending") {
            for (const cell of Array.from(row.children).slice(1, -1)) cell.textContent = "—";
            labels.splice(1, 1);
          }
        }
        const january = label.endsWith("-01") && Number(label.slice(0, 4)) % stride === 0;
        if (period === "year" || (january && index + 4 < series.length)) {
          const year = document.createElement("small");
          year.textContent = label.slice(0, 4);
          if (Number(year.textContent) % (stride * 2)) year.className = "odd";
          bar.append(year);
        }
        bar.setAttribute("aria-label", labels.join(", "));
        bar.tabIndex = index === active ? 0 : -1;
        bar.onfocus = bar.onpointerenter = bar.onclick = () => {
          const old = plot.children[active];
          old.removeAttribute("aria-current");
          old.tabIndex = -1;
          active = index;
          bar.setAttribute("aria-current", "true");
          bar.tabIndex = 0;
          id("detail").textContent = labels.join(" · ");
        };
        bar.onkeydown = event => {
          if (event.key === "ArrowLeft") bar.previousElementSibling?.focus();
          if (event.key === "ArrowRight") bar.nextElementSibling?.focus();
        };
        plot.append(bar);
      });
      plot.children[active].onclick();
    }
    render();
  }

  fetch("/api/creations/history").then(async response => {
    const data = await response.json();
    if (!response.ok) throw new Error(data.detail);
    display(data);
  }).catch(error => { id("status").textContent = "Unable to load history. " + error.message; });
})();
