import { $, $$, app, esc, icon, count, fmtTime, scope } from "./ui.js";
import { message, severityBadge } from "./messages.js";

// Do not put log contents in sessionStorage, even if _msg is the group
// field. This ID is only for remembering an open or closed disclosure.
function keyFor(value) {
  let a = 2166136261,
    b = 5381;
  for (let i = 0; i < value.length; i++) {
    a = Math.imul(a ^ value.charCodeAt(i), 16777619);
    b = Math.imul(b, 33) ^ value.charCodeAt(i);
  }
  return (a >>> 0).toString(36) + "." + (b >>> 0).toString(36);
}
const storage = () => "open-vlogs.open-groups." + scope();
let open = new Map(),
  lastScope;
function loadOpen() {
  if (lastScope === scope()) return;
  lastScope = scope();
  try {
    open = new Map(JSON.parse(sessionStorage.getItem(storage()) || "[]"));
  } catch {
    open = new Map();
  }
}
function remember(key, value) {
  open.delete(key);
  open.set(key, value);
  while (open.size > 500) open.delete(open.keys().next().value);
  try {
    sessionStorage.setItem(storage(), JSON.stringify(Array.from(open)));
  } catch {}
}
export function displayEntries(row) {
  let names = app.display;
  if (names.length === 1 && names[0] === "_msg" && !row._msg) names = Object.keys(row);
  return names.filter((k) => Object.hasOwn(row, k)).map((k) => [k, row[k]]);
}
function field([k, v]) {
  return k === "_msg" ? message(v) : `<span class="group-key">${esc(k)}=</span>${esc(v)}`;
}
function groupEvent(row, id, tags) {
  const expanded = app.expandedRows.has(id);
  const text = displayEntries(row).map(field).join("  ") || "—";
  return `<div class="log-row group-event ${app.selected === id ? "selected" : ""}" data-action="detail" data-value="${id}" tabindex="0" aria-label="Inspect event ${id + 1}">
    <button class="expand" data-action="expand" data-value="${id}" aria-expanded="${expanded}" aria-label="Expand event ${id + 1}">${icon(expanded ? "chevron-down" : "chevron-right", 14)}</button>
    ${row._time ? `<span class="date" title="${esc(row._time)}">${esc(fmtTime(row._time))}</span>` : ""}${severityBadge(row)}
    <span class="group-text">${text}</span>
  </div>${expanded ? tags(row, id) : ""}`;
}
function order([k, a], [j, b]) {
  const cmp = k.localeCompare(j, undefined, { numeric: true });
  switch (app.groupOrder) {
    case "first":
      return 0;
    case "asc":
      return cmp;
    case "desc":
      return -cmp;
    case "fewest":
      return a.length - b.length || cmp;
    default:
      return b.length - a.length || cmp;
  }
}
export function renderGroups(root, tags) {
  loadOpen();
  const groups = new Map();
  app.rows.forEach((row, id) => {
    const value = app.by && Object.hasOwn(row, app.by) ? row[app.by] : "";
    if (!groups.has(value)) groups.set(value, []);
    groups.get(value).push(id);
  });
  const entries = Array.from(groups.entries()).sort(order);
  const body = (ids) => ids.map((id) => groupEvent(app.rows[id], id, tags)).join("");
  if (!app.by) {
    root.innerHTML = `<div class="group-body">${body(entries[0]?.[1] || [])}</div>`;
    return;
  }
  root.innerHTML = entries
    .map(([value, ids], i) => {
      const key = keyFor(JSON.stringify([app.by, value]));
      const expanded = open.get(key) ?? i === 0;
      return `<details class="group-line" data-group-key="${key}" ${expanded ? "open" : ""}>
     <summary class="group-head">${icon("chevron-right", 14)} <strong class="truncate" title="${esc(app.by)}">${esc(app.by)}</strong>
       <span class="mono truncate" title="${esc(value)}">${esc(value || "(empty)")}</span><span class="count">${count(ids.length)} on page</span></summary>
     <div class="group-body">${expanded ? body(ids) : ""}</div></details>`;
    })
    .join("");
  $$(".group-line", root).forEach((el, i) => {
    const initial = el.open;
    let last = initial;
    el.ontoggle = () => {
      if (!el.isConnected || el.open === last) return;
      last = el.open;
      remember(el.dataset.groupKey, last);
      const block = $(".group-body", el);
      if (el.open && !block.childElementCount) block.innerHTML = body(entries[i][1]);
    };
  });
}
