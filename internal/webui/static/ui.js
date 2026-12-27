import { effectiveZone, validZone, offsetMillis, formatTime, endMillis } from "./timezone.js";
import { filtered, quoteField } from "./syntax.js";
export { quoteField };
import { icon } from "./icons.js";
export { icon };
export const $ = (selector, root = document) => root.querySelector(selector);
export const $$ = (selector, root = document) => [...root.querySelectorAll(selector)];
export const esc = (value) =>
  String(value ?? "").replace(
    /[&<>"']/g,
    (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[ch],
  );
export const count = (n) => Number(n || 0).toLocaleString("en-US", { maximumFractionDigits: 2 });
export const compact = (n) =>
  new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 }).format(n);
export const size = (n) => {
  const i = Math.min(Math.floor(Math.log(Math.max(1, n)) / Math.log(1024)), 4);
  return count(n / 1024 ** i) + " " + ["B", "KiB", "MiB", "GiB", "TiB"][i];
};
export const read = (key, fallback) => {
  try {
    return JSON.parse(localStorage.getItem("open-vlogs." + key)) ?? fallback;
  } catch {
    return fallback;
  }
};
export const save = (key, value) => {
  try {
    localStorage.setItem("open-vlogs." + key, JSON.stringify(value));
  } catch {
    toast("Browser storage is unavailable");
  }
};
export const ranges = {
  300: "Last 5 minutes",
  900: "Last 15 minutes",
  1800: "Last 30 minutes",
  3600: "Last 1 hour",
  10800: "Last 3 hours",
  21600: "Last 6 hours",
  43200: "Last 12 hours",
  86400: "Last 24 hours",
  172800: "Last 2 days",
  604800: "Last 7 days",
  2592000: "Last 30 days",
  7776000: "Last 90 days",
  15552000: "Last 180 days",
  31536000: "Last 1 year",
  0: "All time",
};
const url = new URL(location.href);
const sample = url.searchParams.get("sample") === "1";
const query = url.searchParams.get("query") || "*";
const tenant = url.searchParams.get("tenant") || read("tenant", "0:0");
const pageSize = Number(url.searchParams.get("pageSize"));
const linkedSize = Number.isInteger(pageSize) && pageSize >= 1 && pageSize <= 1000;
export const app = {
  sample,
  query,
  // A server pin overrides the selection without replacing it. A rewrite
  // can guide follow-up requests before the search is safe to commit.
  selectedTenant: /^\d+:\d+$/.test(tenant) ? tenant : "0:0",
  provisionalTenant: null,
  get pinnedTenant() {
    const pin = this.workspace?.tenant;
    return pin ? pin.account_id + ":" + pin.project_id : null;
  },
  get tenant() {
    return this.pinnedTenant ?? this.provisionalTenant ?? this.selectedTenant;
  },
  workspace: null,
  page: 0,
  limit: linkedSize ? pageSize : read("limit", 100),
  linkedSize,
  ascending: url.searchParams.get("sort") === "asc",
  duration: Number(url.searchParams.get("range") ?? 3600),
  start: Number(url.searchParams.get("start")),
  end: Number(url.searchParams.get("end")),
  group: url.searchParams.get("group") ?? (sample ? "level" : ""),
  step: Number(url.searchParams.get("step") || 0),
  auto: 0,
  hiddenSeries: new Set(),
  filters: [],
  view: url.searchParams.get("view") || "logs",
  sidebar: "fields",
  rows: [],
  facets: [],
  fields: [],
  series: [],
  total: null,
  live: false,
  cumulative: false,
  chartType: "bars",
  expanded: new Set(["level", "service", "region", "severity_text", "app"]),
  values: new Map(),
  shown: new Set(),
  selected: null,
  wrap: read("wrap", false),
  zone: url.searchParams.get("tz") || read("zone", read("utc", false) ? "UTC" : "local"),
  followTime: url.searchParams.has("syncTime")
    ? url.searchParams.get("syncTime") !== "0"
    : read("followTime", true),
  manualTimeFor: url.searchParams.get("manual") === "1" ? query : null,
  timeAnchor: url.searchParams.get("at") || null,
  dense: read("dense", false),
  ansi: read("ansi", false),
  links: read("links", true),
  columnWidths: Object.create(null),
  visible: [],
  chartHidden: false,
  logsHidden: url.searchParams.get("hide_logs") === "true",
  // Another tab can change this list between opening a panel and acting on it.
  get saved() {
    return read("saved", []);
  },
  timeHistory: [],
  request: null,
  tail: null,
  timers: {},
  busy: false,
  statsRows: null,
};
if (!["logs", "groups", "json", "stats", "overview"].includes(app.view)) app.view = "logs";
if (!validZone(app.zone)) app.zone = "local";
if (
  !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z$/.test(app.timeAnchor) ||
  !Number.isFinite(Date.parse(app.timeAnchor))
)
  app.timeAnchor = null;
if (!Object.hasOwn(ranges, app.duration)) app.duration = 3600;
if (
  !(
    url.searchParams.has("start") &&
    url.searchParams.has("end") &&
    Number.isSafeInteger(app.start) &&
    Number.isSafeInteger(app.end) &&
    app.start >= -9223372036854 &&
    app.end <= 9223372036854 &&
    app.end > app.start
  )
)
  app.start = app.end = 0;
if (!Number.isFinite(app.step) || app.step < 0) app.step = 0;
if (
  !Number.isInteger(app.limit) ||
  app.limit < 1 ||
  app.limit > 10000 ||
  (app.limit > 1000 && read("warn-large", true))
)
  app.limit = 100;
export const scope = () => (app.sample ? "sample" : app.tenant);
export const logView = () => !app.live && !["overview", "stats"].includes(app.view);
export const chartOnly = () => app.logsHidden && logView();
export const root = new URL("../../", location.href);
export const endpoint = (path) => new URL(path.replace(/^\//, ""), root).href;
export const apiHeaders = () => {
  const [AccountID, ProjectID] = app.tenant.split(":");
  return app.sample ? { "X-Open-VLogs-Workspace": "sample" } : { AccountID, ProjectID };
};
export function fullQuery(input = app.query, exceptLabel) {
  // Includes within a label are alternatives. Different labels, ordinary
  // predicates and every exclusion still narrow the search.
  const clauses = [],
    groups = new Map();
  for (const item of app.filters) {
    if (item.labelKey !== undefined && item.labelKey === exceptLabel) continue;
    if (item.labelKey === undefined || item.exclude) clauses.push(item);
    else {
      if (!groups.has(item.labelKey)) groups.set(item.labelKey, []);
      groups.get(item.labelKey).push(item.expression);
    }
  }
  for (const list of groups.values())
    clauses.push({ expression: list.length === 1 ? list[0] : "(" + list.join(" OR ") + ")" });
  return filtered(input, clauses);
}
export function queryTime() {
  if (app.end > app.start)
    return { start: new Date(app.start).toISOString(), end: new Date(app.end).toISOString() };
  if (!app.duration) return {};
  const end = Date.now();
  return { start: new Date(end - app.duration * 1000).toISOString(), end: new Date(end).toISOString() };
}
export function displayedRange() {
  if (app.rangeFromQuery && app.bounds) {
    const start = Date.parse(app.bounds.start),
      end = endMillis(app.bounds.end);
    if (end > start) return [start, end];
  }
  return app.end > app.start ? [app.start, app.end] : null;
}
export function bucketOffset(bounds = app.bounds) {
  const time = Date.parse(bounds?.start || bounds?.end);
  return offsetMillis(Number.isFinite(time) ? time : Date.now(), app.zone) / 1000 + "s";
}
export function queryLink() {
  const u = new URL(location.href);
  u.hash = "explore";
  u.search = "";
  const q = u.searchParams;
  q.set("query", fullQuery().trim());
  q.set("range", app.duration);
  if (app.linkedSize && app.limit <= 1000) q.set("pageSize", app.limit);
  q.set("group", app.group);
  q.set("view", app.view);
  if (app.logsHidden) q.set("hide_logs", "true");
  q.set("by", app.by ?? "");
  if (app.groupOrder) q.set("order", app.groupOrder);
  if (app.display) q.set("display", JSON.stringify(app.display));
  q.set("columns", JSON.stringify(app.visible));
  const widths = Object.entries(app.columnWidths).filter(
    ([k]) => !app.visible.length || app.visible.includes(k),
  );
  q.set("widths", JSON.stringify(Object.fromEntries(widths)));
  q.set("wrap", app.wrap ? "1" : "0");
  q.set("chart", app.chartType);
  q.set("top", app.top);
  q.set("stacked", app.stacked ? "1" : "0");
  q.set("cumulative", app.cumulative ? "1" : "0");
  if (app.sample) q.set("sample", "1");
  else q.set("tenant", app.tenant);
  q.set("tz", effectiveZone(app.zone));
  if (!app.followTime) q.set("syncTime", "0");
  if (app.manualTimeFor === app.query) {
    q.set("manual", "1");
    if (app.timeAnchor) q.set("at", app.timeAnchor);
  }
  if (app.end > app.start) {
    q.set("start", app.start);
    q.set("end", app.end);
  }
  if (app.step) q.set("step", app.step);
  if (app.ascending) q.set("sort", "asc");
  return u.href;
}
export async function post(api, params, signal) {
  if (api === "query" && chartOnly()) throw Error("Show logs before requesting rows.");
  const requested = scope();
  const accept = app.acceptTenant;
  const body = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    for (const x of Array.isArray(v) ? v : [v]) if (x !== undefined && x !== null) body.append(k, x);
  }
  const res = await fetch(endpoint("select/logsql/" + api), {
    method: "POST",
    body,
    signal,
    headers: apiHeaders(),
    cache: "no-store",
  });
  if (signal?.aborted || accept !== app.acceptTenant || (!accept && requested !== scope())) {
    res.body?.cancel().catch(() => {});
    throw new DOMException("Search superseded", "AbortError");
  }
  // Errors can be the only replies that identify a proxy's effective tenant.
  // Validate before reading even an error body. Sample reads always need
  // the explicit marker, since their numeric IDs can also mean tenant 0:0.
  const marker = res.headers.get("X-Open-VLogs-Workspace");
  const ids = ["AccountID", "ProjectID"].map((name) => res.headers.get(name));
  const absent = ids.every((id) => id === null);
  const pair = ids.every((id) => /^\d{1,10}$/.test(id) && Number(id) <= 4294967295)
    ? ids.map(Number).join(":")
    : null;
  let tenant;
  if (requested === "sample")
    tenant = marker === "sample" && (absent || pair === "0:0") ? "sample" : null;
  else if (marker !== null) tenant = null;
  else if (!absent) tenant = pair;
  // Legacy successes can lack IDs. A headerless proxy error or syntax-only
  // time-range reply says nothing about which tenant handled the search.
  else if (res.ok && api !== "query_time_range") tenant = requested;
  if (
    tenant !== undefined &&
    (accept ? !accept(tenant, !absent || tenant === "sample") : tenant !== requested)
  ) {
    res.body?.cancel().catch(() => {});
    throw Error("Cannot verify the response workspace.");
  }
  if (!res.ok) {
    const msg = (await res.text()).trim();
    let err = msg;
    try {
      err = JSON.parse(msg).error || msg;
    } catch {}
    throw Object.assign(Error(err || "Request failed (" + res.status + ")"), { status: res.status });
  }
  const state = res.headers.get("VL-Partial-Response");
  const partial = $("#partial");
  if (!signal?.aborted && (state === "true" || (state === "unknown" && partial.hidden))) {
    partial.hidden = false;
    partial.textContent =
      state === "true"
        ? "Partial results. At least one storage node is unavailable."
        : "This stream allows partial results. Completeness cannot be confirmed.";
  }
  return res;
}
export const data = async (api, p, signal) => (await post(api, p, signal)).json();
export const rowData = async (p, signal) =>
  (await (await post("query", p, signal)).text())
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line));
export function fmtTime(value, mode = "short") {
  return formatTime(value, mode, app.zone);
}
export function levelKind(value) {
  const v = String(value ?? "").toLowerCase();
  if (/^(err|fatal|crit|alert|emerg|panic|severe)/.test(v)) return "error";
  if (v.startsWith("warn")) return "warn";
  if (/^(info|notice)/.test(v)) return "info";
  if (v === "success") return "success";
  return "debug";
}
export function seriesColor(value, i, key = app.group) {
  if (/level|severity|priority/i.test(key))
    return {
      info: "var(--blue)",
      error: "var(--red)",
      warn: "var(--amber)",
      success: "var(--teal)",
      debug: "var(--slate)",
    }[levelKind(value)];
  return [
    "var(--chart)",
    "var(--teal)",
    "#67aafa",
    "var(--amber)",
    "#ba79d3",
    "#f3848a",
    "#76c9c0",
    "#9198af",
  ][i % 8];
}
export const eq = (k, v) => quoteField(k) + ":=" + JSON.stringify(String(v ?? ""));
export const action = (op, label, ico, val = "", css = "btn") =>
  `<button class="${css}" data-action="${esc(op)}" data-value="${esc(val)}">${ico ? icon(ico) : ""}${esc(label)}</button>`;
export const tiny = (op, label, ico, val = "") =>
  `<button class="icon-btn" data-action="${esc(op)}" title="${esc(label)}" aria-label="${esc(label)}" data-value="${esc(val)}">${icon(ico)}</button>`;
export const item = (op, label, val = "", selected = false, ico = "") =>
  `<button role="menuitem" data-action="${esc(op)}" data-value="${esc(val)}" class="menu-item ${selected ? "chosen" : ""}">${ico ? icon(ico, 15) : ""}<span class="truncate">${esc(label)}</span>${selected ? icon("check", 15) : ""}</button>`;
export const skeleton = () =>
  `<div class="skeleton">${Array.from({ length: 8 }, (_, i) => `<div class="loading-gradient" style="width:${90 - ((i * 31) % 42)}%"></div>`).join("")}</div>`;
export function toast(text) {
  const t = $("#toast"),
    parent = $("#dialog").open ? $("#dialog") : document.body;
  parent.append(t);
  t.textContent = text;
  t.hidden = false;
  clearTimeout(app.timers.toast);
  app.timers.toast = setTimeout(() => (t.hidden = true), 3200);
}
export async function copy(text) {
  const owner = app.acceptTenant;
  try {
    await navigator.clipboard.writeText(text);
    toast("Copied to clipboard");
  } catch {
    // A delayed permission denial must not reopen an older search's data.
    if (owner !== app.acceptTenant) return;
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.style.cssText = "position:fixed;top:0;opacity:0";
    document.body.append(ta);
    ta.select();
    const ok = document.execCommand("copy");
    ta.remove();
    if (ok) toast("Copied to clipboard");
    else modal("Copy text", `<textarea class="full" rows="5" readonly>${esc(text)}</textarea>`);
  }
}
export function download(blob, name) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = name;
  document.body.append(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(a.href), 3000);
}
export function closeMenu() {
  const m = $("#popover");
  m.hidden = true;
  m.replaceChildren();
  m.anchor = null;
}
export function menu(anchor, content, { width = 215, left = false } = {}) {
  const m = $("#popover");
  if (!m.hidden && m.anchor === anchor) {
    closeMenu();
    return;
  }
  const pos = anchor.getBoundingClientRect();
  m.hidden = false;
  m.innerHTML = content;
  m.anchor = anchor;
  m.style.cssText = `width:${Math.min(width, innerWidth - 20)}px;visibility:hidden;`;
  const w = m.offsetWidth,
    h = m.offsetHeight;
  m.style.left = Math.min(innerWidth - w - 10, Math.max(10, left ? pos.left : pos.right - w)) + "px";
  m.style.top =
    Math.max(
      8,
      pos.bottom + h + 9 > innerHeight ? Math.min(innerHeight - h - 8, pos.top - h - 6) : pos.bottom + 6,
    ) + "px";
  m.style.visibility = "visible";
}
export function modal(title, body, foot = "", cls = "") {
  closeMenu();
  const d = $("#dialog");
  if (d.contains($("#toast"))) document.body.append($("#toast"));
  d.className = cls;
  d.innerHTML = `<div class="modal-head"><h2>${esc(title)}</h2>${tiny("dismiss", "Close", "x")}</div><div class="modal-content">${body}</div>${foot ? `<div class="modal-foot">${foot}</div>` : ""}`;
  if (!d.open) d.showModal();
  // Focus before returning. A delayed focus can steal the first keystroke
  // from a different field the user has already selected.
  $(".modal-content input:not([type=checkbox])", d)?.focus({ preventScroll: true });
  return d;
}
export function notice(msg) {
  const el = $("#notice");
  el.hidden = !msg;
  el.textContent = msg || "";
}
export const pretty = (obj) =>
  esc(JSON.stringify(obj, null, 2)).replace(
    /&quot;((?:(?!&quot;).)*?)&quot;(:?)/g,
    (_, v, sep) => `<span class="${sep ? "json-key" : "json-value"}">&quot;${v}&quot;</span>${sep}`,
  );
