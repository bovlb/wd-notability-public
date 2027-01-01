(() => {
  "use strict";

  const cache = new Map();
  const pending = new Map();
  let running = false;
  const normalize = name => name.replaceAll("_", " ").trim().replace(/^./u, c => c.toUpperCase());

  async function query(names) {
    const results = new Map(names.map(name => [name, []]));
    let continuation;
    do {
      const response = await fetch("https://www.wikidata.org/w/api.php?origin=*", {
        method: "POST", credentials: "omit", signal: AbortSignal.timeout(15000),
        body: new URLSearchParams({
          action: "query", format: "json", formatversion: "2", list: "blocks",
          bkusers: names.join("|"), bkprop: "user|by|reason|expiry|flags|restrictions",
          bklimit: "max", ...continuation,
        }),
      });
      if (!response.ok) throw new Error("Block lookup failed");
      const data = await response.json();
      if (!Array.isArray(data.query?.blocks)) throw new Error("Invalid block response");
      for (const block of data.query.blocks) {
        if (block.user && !block.deferred && !(Date.parse(block.expiry) <= Date.now())) results.get(normalize(block.user))?.push(block);
      }
      continuation = data.continue;
    } while (continuation);
    return results;
  }

  async function drain() {
    while (pending.size) {
      const names = [];
      for (const name of pending.keys()) {
        names.push(name);
        if (names.length === 50) break;
      }
      let results;
      try {
        results = await query(names);
      } catch {
        // Keep failed checks distinct from accounts with no current block.
        results = new Map();
      }
      for (const name of names) {
        pending.get(name)(results.get(name));
        pending.delete(name);
      }
    }
    running = false;
  }

  function lookup(name) {
    const cached = cache.get(name);
    if (cached && cached.until > Date.now()) return cached.promise;
    const promise = new Promise(resolve => pending.set(name, resolve));
    cache.set(name, { promise, until: Infinity });
    promise.then(blocks => {
      const ttl = blocks ? 300000 : 15000;
      const until = (blocks || []).reduce((time, block) =>
        Math.min(time, Date.parse(block.expiry) || Infinity), Date.now() + ttl);
      cache.set(name, { promise, until });
    });
    if (!running) {
      running = true;
      queueMicrotask(drain);
    }
    return promise;
  }

  function describe(block) {
    const parts = [block.partial ? "Partial" : "Sitewide"];
    for (const [kind, values] of Object.entries(block.restrictions || {})) {
      const list = Array.isArray(values) ? values : [values];
      if (list.length) parts.push(kind + ": " + list.map(value => value.title ?? value.name ?? value.id ?? value).join(", "));
    }
    if (block.by) parts.push("Blocked by " + block.by);
    if (block.expiry) parts.push(block.expiry === "infinity" ? "Indefinite" : "Expires " + block.expiry);
    if (block.reason) parts.push(block.reason);
    return parts.join(" · ");
  }

  function logLink(name, label, title) {
    const link = document.createElement("a");
    link.href = "https://www.wikidata.org/w/index.php?" + new URLSearchParams({
      title: "Special:Log", type: "block", page: "User:" + name,
    });
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    link.textContent = label;
    link.title = title;
    return link;
  }

  async function editor(target, username) {
    const name = normalize(username);
    const blocks = await lookup(name);
    if (!blocks) target.append(" (block status unavailable)");
    else if (blocks.length) {
      const link = logLink(name, "🚫", blocks.map(describe).join("\n"));
      link.setAttribute("aria-label", `${name} is blocked on Wikidata. View block log`);
      target.append(" ", link);
    }
  }

  async function summary(target, editors, overall = false) {
    const names = [...new Set(editors.map(normalize).filter(Boolean))];
    const results = await Promise.all(names.map(lookup));
    const blocked = names.filter((_, i) => results[i]?.length);
    const missing = results.filter(value => !value).length;
    if (blocked.length) {
      const details = document.createElement("details");
      const heading = document.createElement("summary");
      const denominator = overall && !missing ? " of " + names.length + " editors" : "";
      heading.textContent = `🚫 ${blocked.length}${denominator}`;
      heading.setAttribute("aria-label", `${blocked.length}${denominator} blocked on Wikidata`);
      details.append(heading);
      const lines = [];
      results.forEach((blocks, i) => {
        if (!blocks?.length) return;
        const info = blocks.map(describe).join("\n");
        lines.push(names[i] + " — " + info);
        const row = document.createElement("div");
        row.append(logLink(names[i], names[i], info), " — ", info);
        details.append(row);
      });
      heading.title = lines.join("\n");
      target.append(details);
    }
    if (missing) target.append(` Block status unavailable for ${missing} of ${names.length} editors.`);
  }

  globalThis.wikidataBlocks = { editor, summary };
})();
