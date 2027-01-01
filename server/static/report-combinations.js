"use strict";

const formatCount = new Intl.NumberFormat("en").format;

// These groups overlap. Only the underlying classes belong in stacked bars.
const reportCombinations = (() => {
  const removed = ["DELETED", "REDIRECT"];
  const atRisk = ["EMPTY", "NONE"];
  const groups = {
    REMOVED: removed,
    "AT-RISK": atRisk,
    PROBLEM: [...removed, ...atRisk],
  };
  const percent = new Intl.NumberFormat("en", { style: "percent", maximumFractionDigits: 1 });

  function create(parent, select) {
    const entries = Object.entries(groups).map(([name, members]) => {
      const element = document.createElement(select ? "button" : "span");
      element.className = "combination";
      element.title = members.join(" + ");
      if (select) {
        element.type = "button";
        element.onclick = () => select(members);
      }
      for (const member of members) {
        const dot = document.createElement("span");
        dot.className = "swatch bucket-" + member.toLowerCase();
        dot.title = member;
        element.append(dot);
      }
      const label = document.createElement("span");
      label.textContent = name;
      element.append(label);
      parent.append(element);
      return { name, members, element, label };
    });
    return {
      update(countFor, total) {
        for (const { name, members, label } of entries) {
          const count = members.reduce((sum, member) => sum + countFor(member), 0);
          const share = total ? count / total : 0;
          const rate = count && share < 0.001 ? "<0.1%" : percent.format(share);
          label.textContent = name + " " + formatCount(count) + (total ? " · " + rate : "");
        }
      },
      markSelection(selected) {
        for (const { members, element } of entries) {
          element.ariaPressed = String(selected.size === members.length && members.every(name => selected.has(name)));
        }
      },
    };
  }
  return { groups, create };
})();
