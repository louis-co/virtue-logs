// The stored label set is authoritative. Loki metadata, for example, can
// overwrite an ordinary field without changing the stream it arrived on.
import {
  $,
  $$,
  app,
  action,
  count,
  data,
  eq,
  esc,
  fullQuery,
  icon,
  save,
  read,
  scope,
  tiny,
} from "./ui.js";

const literal = /"(?:[^"\\]|\\.)*"/y;
function unquote(s, start) {
  literal.lastIndex = start;
  const match = literal.exec(s);
  if (!match) throw Error("Missing label string");
  // strconv.Quote also uses \a, \v, \xNN and \UNNNNNNNN. Match whole
  // escapes so a literal backslash before xNN remains a backslash.
  const text = match[0].replace(/\\(?:x[\da-f]{2}|U[\da-f]{8}|.)/gi, (raw) => {
    if (raw === "\\a") return "\\u0007";
    if (raw === "\\v") return "\\u000b";
    if (raw[1] === "x" || raw[1] === "U")
      return JSON.stringify(String.fromCodePoint(parseInt(raw.slice(2), 16))).slice(1, -1);
    return raw;
  });
  return [JSON.parse(text), literal.lastIndex];
}
export function labelsOf(s) {
  const labels = new Map();
  if (typeof s !== "string" || !s.startsWith("{") || !s.endsWith("}")) return labels;
  let i = 1;
  try {
    while (i < s.length - 1) {
      let key, value;
      if (s[i] === '"') [key, i] = unquote(s, i);
      else {
        const end = s.indexOf("=", i);
        if (end <= i) return new Map();
        key = s.slice(i, end).trim();
        i = end;
      }
      if (!key || labels.has(key) || s[i++] !== "=") return new Map();
      [value, i] = unquote(s, i);
      labels.set(key, value);
      if (i === s.length - 1) break;
      if (s[i++] !== "," || i === s.length - 1) return new Map();
    }
  } catch {
    return new Map();
  }
  return labels;
}
export function fieldEntries(row) {
  const labels = labelsOf(row._stream);
  const pairs = Array.from(labels, ([k, v]) => [k, v, "label"]);
  for (const [k, v] of Object.entries(row)) {
    if (k === "_msg" || labels.get(k) === v) continue;
    if (k === "_stream" && row._stream_id) pairs.push([k, v, "stream", row._stream_id]);
    else pairs.push([k, v]);
  }
  return pairs;
}
export function fieldFilter([k, v, kind, id], exclude = false) {
  const isLabel = kind === "label",
    any = isLabel && v === null;
  const stream = isLabel || k === "_stream" || k === "_stream_id";
  let expr;
  if (isLabel) expr = "{" + JSON.stringify(k) + (any ? '!=""' : "=" + JSON.stringify(v)) + "}";
  else if (k === "_stream" && !id) {
    const labels = labelsOf(v);
    if (!labels.size) throw Error("Use a stream ID to select an unlabelled stream");
    expr =
      "{" +
      Array.from(labels, ([key, value]) => JSON.stringify(key) + "=" + JSON.stringify(value)).join(",") +
      "}";
  } else if (k === "_stream_id" || k === "_stream") {
    const value = id || v;
    if (!/^[\da-f]{48}$/i.test(value)) throw Error("This result has no valid stream ID");
    expr = "_stream_id:" + JSON.stringify(value);
  } else expr = eq(k, v);
  const label = k + (exclude ? " ≠ " : " = ") + (any ? "Any value" : v || "(empty)");
  return {
    label,
    expression: (exclude ? "NOT " : "") + expr,
    stream,
    ...(isLabel ? { labelKey: k, value: v, exclude } : {}),
  };
}
export function selectFilter(filter) {
  const { labelKey: key, value, expression } = filter;
  if (key === undefined) {
    if (!app.filters.some((f) => f.expression === expression)) app.filters.push(filter);
    return;
  }
  const wasSelected = app.filters.some((f) => f.expression === expression);
  app.filters = app.filters.filter(
    (f) => f.labelKey !== key || (value !== null && f.value !== null && f.value !== value),
  );
  if (!wasSelected) app.filters.push(filter);
}
export function streamChips(row) {
  return Array.from(
    labelsOf(row._stream),
    ([k, v]) =>
      `<button class="tag stream-tag" data-action="include" data-value="${esc(JSON.stringify([k, v, "label"]))}" title="Filter by stream label">${icon("layers", 12)}<b>${esc(k)}</b> ${esc(v)}</button>`,
  ).join("");
}

// Search is local as long as the server returned all values. Once the
// cap is reached, pass the substring to the server instead of searching
// a partial list as if it were complete.
const cap = 1000,
  batch = 30;
let current = null;
function entry(term = "") {
  return {
    term,
    values: [],
    loading: false,
    done: false,
    overflow: false,
    limit: batch,
    error: "",
    version: 0,
  };
}
export function clearLabels() {
  current?.controller.abort();
  current = null;
}
export function refreshLabels(params, signal) {
  if (app.sidebar !== "labels") return;
  const last = current?.scope === scope() ? current : null;
  const state = init(params, signal);
  if (last) {
    state.open = last.open;
    for (const field of last.open) {
      const old = last.items.get(field);
      if (old) state.items.set(field, { ...entry(old.term), everOverflow: old.everOverflow });
    }
  }
  return Promise.allSettled([load(state), ...Array.from(state.open, (key) => load(state, key))]);
}
function init(params, signal) {
  clearLabels();
  const controller = new AbortController();
  if (signal?.aborted) controller.abort();
  else
    signal?.addEventListener("abort", () => controller.abort(), {
      once: true,
      signal: controller.signal,
    });
  current = {
    scope: scope(),
    params,
    controller,
    sort: read("label-sort." + scope(), "hits"),
    pinned: read("label-pinned." + scope(), false),
    open: new Set(),
    items: new Map(),
    names: entry($("#find-field").value),
  };
  return current;
}
function getItem(state, key) {
  if (key === undefined) return state.names;
  if (!state.items.has(key)) state.items.set(key, entry());
  return state.items.get(key);
}
async function load(state, key) {
  const group = getItem(state, key),
    version = ++group.version;
  group.loading = true;
  group.error = "";
  group.limit = batch;
  group.pending?.abort();
  const ctl = (group.pending = new AbortController());
  const { signal } = state.controller;
  if (signal.aborted) return;
  const abort = () => ctl.abort();
  signal.addEventListener("abort", abort, { once: true });
  const names = key === undefined;
  const filter = group.term && group.everOverflow ? group.term : "";
  if (state === current) show();
  try {
    // Leave this label out of its own picker, so selecting one value
    // does not hide all alternatives. Server-side ACLs still apply.
    const query = names ? state.params.query : fullQuery(app.query, key);
    const request = (exact) =>
      data(
        names ? "stream_field_names" : "stream_field_values",
        {
          ...state.params,
          query,
          ignore_pipes: 1,
          field: key,
          filter: filter || undefined,
          filter_ignore_case: 1,
          limit: cap + 1,
          include_total: exact ? 1 : undefined,
        },
        ctl.signal,
      );
    let result;
    try {
      result = await request(true);
    } catch (e) {
      // High-cardinality logs may exceed the per-query memory quota.
      // Keep a bounded picker available even when exact counts fail.
      if (!e.message.includes("query memory limit") || ctl.signal.aborted) throw e;
      result = await request(false);
    }
    if (version !== group.version || ctl.signal.aborted) return;
    const vs = result.values || [];
    group.total = result.total;
    group.overflow = vs.length > cap;
    group.everOverflow ||= group.overflow;
    group.values = vs.slice(0, cap);
    group.done = true;
    if (group.everOverflow && filter !== group.term) return load(state, key);
  } catch (e) {
    if (!ctl.signal.aborted) group.error = e.message;
  } finally {
    signal.removeEventListener("abort", abort);
    if (version === group.version && !ctl.signal.aborted && state === current) {
      group.loading = false;
      show();
    }
  }
}
function updateSearch(state, key, text) {
  const group = getItem(state, key);
  group.term = text;
  group.limit = batch;
  clearTimeout(group.timer);
  if (group.everOverflow) {
    group.pending?.abort();
    group.loading = true;
    group.timer = setTimeout(() => {
      if (state === current) load(state, key);
    }, 180);
  }
  show();
}
function sorted(group, selected, state) {
  const vs = new Map(group.values.map((v) => [v.value, v]));
  for (const value of selected) if (!vs.has(value)) vs.set(value, { value });
  const f = group.term.toLocaleLowerCase();
  const compare = (a, b) => a.value.localeCompare(b.value, undefined, { numeric: true });
  const direction = state.sort.endsWith("-reverse") ? -1 : 1;
  return Array.from(vs.values())
    .filter(
      ({ value }) =>
        selected.has(value) ||
        !f ||
        value.toLocaleLowerCase().includes(f) ||
        (group === state.names &&
          state.items.get(value)?.values.some((item) => item.value.toLocaleLowerCase().includes(f))),
    )
    .sort(
      (a, b) =>
        (state.pinned ? Number(selected.has(b.value)) - Number(selected.has(a.value)) : 0) ||
        direction *
          (state.sort.startsWith("hits")
            ? (b.hits || 0) - (a.hits || 0) || compare(a, b)
            : compare(a, b)),
    );
}
function status(group, n, field) {
  let html = "";
  if (group.error)
    html +=
      `<span class="label-status" role="alert">${esc(group.error)}</span>` +
      action("label-retry", "Try again", "refresh-cw", JSON.stringify(field ?? null), "facet-more");
  else if (group.loading) html += '<span class="label-status" role="status">Reading labels…</span>';
  else if (!n) html += '<span class="label-status">No matches</span>';
  if (group.overflow)
    html += `<span class="label-status">${group.total ? "Showing up to 1,000 of " + count(group.total) + " matches." : "More than 1,000 matches. Counts unavailable."} Narrow your search.</span>`;
  if (n > group.limit)
    html += action(
      "label-more",
      "Show " + Math.min(batch, n - group.limit) + " more",
      "",
      JSON.stringify(field ?? null),
      "facet-more",
    );
  return html;
}
function show() {
  if (current && app.sidebar === "labels" && current.scope === scope()) paint(current);
}
function showHits(n) {
  return n > 0 ? count(n) : "—";
}
function valueRow(key, { value, hits }, selection, total) {
  const pair = JSON.stringify([key, value, "label"]);
  const text = value === null ? "Any value" : value;
  const pct = hits && total ? Math.min(100, (hits * 100) / total) : 0;
  const selected = selection ? (selection.exclude ? "minus" : "check") : "";
  return `<div class="facet-value label-value ${selected}" style="--percent:${pct.toFixed(2)}%">
  <button data-action="include" data-value="${esc(pair)}" aria-pressed="${!!selection && !selection.exclude}" title="${esc((selected === "check" ? "Remove " : "Include ") + text)}">
    ${selected ? icon(selected, 13) : ""}<span class="truncate">${esc(text)}</span><span class="facet-count">${value === null ? "" : showHits(hits)}</span></button>
  <button class="negate" data-action="exclude" data-value="${esc(pair)}" title="${esc((selected === "minus" ? "Remove exclusion for " : "Exclude ") + text)}" aria-pressed="${selected === "minus"}">${icon("minus", 13)}</button></div>`;
}
function body(state, key) {
  const group = getItem(state, key);
  const selection = new Map(app.filters.filter((f) => f.labelKey === key).map((f) => [f.value, f]));
  const values = sorted(group, new Set([...selection.keys()].filter((v) => v !== null)), state);
  const total = group.values.reduce((n, v) => n + v.hits, 0);
  return `<div class="facet-values">
    <div class="filter-search">${icon("search", 13)}<input class="label-search" data-field="${esc(key)}" value="${esc(group.term)}" autocomplete="off" placeholder="Find a value…" aria-label="${esc("Search values of " + key)}"></div>
    ${valueRow(key, { value: null }, selection.get(null), 0)}
    ${values
      .slice(0, group.limit)
      .map((v) => valueRow(key, v, selection.get(v.value), total))
      .join("")}${status(group, values.length, key)}</div>`;
}
function paint(state) {
  const root = $("#facet-list");
  const previous = document.activeElement;
  const focus = previous.matches(".label-search")
    ? [previous.dataset.field, previous.selectionStart, previous.selectionEnd]
    : null;
  const scroll = root.scrollTop;
  const chosen = new Set(app.filters.map((f) => f.labelKey).filter((k) => k !== undefined));
  const names = sorted(state.names, chosen, state);
  const sort = (key, title) =>
    `<button data-action="label-sort" data-value="${key}" aria-pressed="${state.sort.startsWith(key)}">${title}${state.sort.startsWith(key) ? icon((key === "hits") !== state.sort.endsWith("-reverse") ? "arrow-down" : "arrow-up", 12) : ""}</button>`;
  root.innerHTML = `<div class="label-toolbar"><span>Labels</span><button data-action="label-pin" title="Pin selected labels" aria-label="Pin selected labels" aria-pressed="${state.pinned}">${icon("pin", 12)}</button>${sort("hits", "Hits")}${sort("name", "Name")}</div>
  ${names
    .slice(0, state.names.limit)
    .map(({ value: k, hits }) => {
      const open = state.open.has(k);
      return `<div class="facet-block"><button class="facet-head" data-action="label-toggle" data-value="${esc(k)}" aria-expanded="${open}">${icon(open ? "chevron-down" : "chevron-right", 13)}${chosen.has(k) ? icon("layers", 13) : ""}<span class="truncate" title="${esc(k)}">${esc(k)}</span><span class="badge">${showHits(hits)}</span></button>${open ? body(state, k) : ""}</div>`;
    })
    .join("")}${status(state.names, names.length)}`;
  if (focus) {
    const input = $$(".label-search", root).find((el) => el.dataset.field === focus[0]);
    input?.focus({ preventScroll: true });
    input?.setSelectionRange(focus[1], focus[2]);
  }
  root.scrollTop = scroll;
}
export function renderLabels() {
  if (
    !current ||
    current.scope !== scope() ||
    current.params.query !== fullQuery() ||
    current.controller.signal.aborted
  ) {
    return refreshLabels({ query: fullQuery(), ...app.bounds }, (app.live ? app.tail : app.request)?.signal);
  }
  const term = $("#find-field").value;
  if (term !== current.names.term) updateSearch(current, undefined, term);
  else show();
}
export function labelAction(op, value) {
  const state = current;
  if (!state) return;
  if (op === "label-toggle") {
    if (state.open.has(value)) state.open.delete(value);
    else {
      state.open.add(value);
      const group = getItem(state, value);
      if (!group.done && !group.loading) return load(state, value);
    }
  } else if (op === "label-pin") {
    state.pinned = !state.pinned;
    save("label-pinned." + scope(), state.pinned);
  } else if (op === "label-sort") {
    state.sort = value === state.sort ? value + "-reverse" : value;
    save("label-sort." + scope(), state.sort);
  } else if (op === "label-more" || op === "label-retry") {
    const key = JSON.parse(value) ?? undefined;
    if (op === "label-retry") return load(state, key);
    getItem(state, key).limit += batch;
  }
  show();
}
$("#facet-list").addEventListener("input", (e) => {
  if (current && e.target.matches(".label-search") && !e.isComposing)
    updateSearch(current, e.target.dataset.field, e.target.value);
});
