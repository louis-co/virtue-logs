import {
  $,
  $$,
  app,
  esc,
  icon,
  count,
  fmtTime,
  levelKind,
  seriesColor,
  quoteField,
  action,
  tiny,
  scope,
  pretty,
  data,
  chartOnly,
  logView,
  skeleton,
} from "./ui.js";
import { renderGroups } from "./groups.js";
import { message, severityBadge } from "./messages.js";
import { saveView, refreshPicker } from "./presentation.js";
import { renderStats } from "./stats.js";
import { renderOverview, overviewCaption } from "./overview.js";
import { renderLabels, fieldEntries } from "./labels.js";
import { fullQuery, displayedRange } from "./ui.js";
import { addStage, splitQuery } from "./syntax.js";
const prefer = [
  "level",
  "severity_text",
  "service",
  "service.name",
  "app",
  "job",
  "region",
  "env",
  "host",
  "namespace",
  "method",
  "http.status",
  "status",
  "route",
  "duration_ms",
  "trace_id",
  "_stream",
  "_stream_id",
  "_msg",
  "_time",
];
const title = {
  _time: "Timestamp",
  _msg: "Message",
  _stream: "Stream",
  _stream_id: "Stream ID",
  level: "Level",
  service: "Service",
  severity_text: "Severity",
  severity_number: "Severity",
  "service.name": "Service",
};
const orderOf = (k) => (prefer.includes(k) ? prefer.indexOf(k) : k.startsWith("_") ? 200 : 100);
export function fieldList() {
  const names = [
    ...new Set([
      ...app.fields.map((f) => f.value),
      ...app.facets.map((f) => f.field_name),
      ...app.rows.slice(0, 30).flatMap((r) => Object.keys(r)),
    ]),
  ].filter(Boolean);
  return names.sort((a, b) => orderOf(a) - orderOf(b) || a.localeCompare(b));
}
export async function fetchFields(params, signal) {
  // A failure on one endpoint must not let its sibling's tenant check
  // arrive after the search commits history.
  const replies = await Promise.allSettled([
    data(
      "facets",
      {
        ...params,
        ignore_pipes: 1,
        keep_const_fields: 1,
        limit: 25,
        max_values_per_field: 250,
        max_value_len: 128,
      },
      signal,
    ),
    data("field_names", { ...params, ignore_pipes: 1, limit: 500 }, signal),
  ]);
  if (signal.aborted) return;
  const failure = replies.find((reply) => reply.status === "rejected");
  if (failure) throw failure.reason;
  const [facets, fields] = replies.map((reply) => reply.value);
  app.facets = facets.facets || [];
  app.fields = fields.values || [];
  app.values.clear();
  for (const f of app.facets)
    app.values.set(
      f.field_name,
      f.values.map((v) => ({ value: v.field_value, hits: v.hits })),
    );
  if (![...app.expanded].some((k) => app.values.has(k))) app.expanded.add(fieldList()[0]);
  refreshPicker(fieldList());
  return renderFields();
}
export function renderFields() {
  const node = $("#facet-list"),
    input = $("#find-field");
  const filter = input.value.toLowerCase();
  $$("[data-action=sidebar]").forEach((b) =>
    b.setAttribute("aria-pressed", String(b.dataset.value === app.sidebar)),
  );
  input.placeholder =
    app.sidebar === "fields"
      ? "Find a field…"
      : app.sidebar === "labels"
        ? "Find a stream label…"
        : "Find a stream…";
  if (app.sidebar === "labels") return renderLabels();
  if (app.sidebar === "streams") return renderStreams(node, filter);
  const names = fieldList().filter(
    (k) =>
      k.toLowerCase().includes(filter) ||
      (app.values.get(k) || []).some((v) => v.value.toLowerCase().includes(filter)),
  );
  node.innerHTML =
    names
      .map((k) => {
        const all = app.values.get(k);
        const open = app.expanded.has(k);
        const vs = (all || []).filter(
          (v) => !filter || k.toLowerCase().includes(filter) || v.value.toLowerCase().includes(filter),
        );
        const shown = app.shown.has(k) ? vs : vs.slice(0, k === "service" ? 6 : 5);
        const total = app.total || vs.reduce((sum, v) => sum + v.hits, 0);
        const rows = shown
          .map((v, i) => {
            const frac = total ? Math.min(100, (100 * v.hits) / total) : 0;
            const swatch = /level|severity_text|priority/.test(k);
            const color = swatch ? seriesColor(v.value, i, k) : "var(--accent)";
            const payload = esc(JSON.stringify([k, v.value]));
            const name = v.value || "(empty)";
            return `<div class="facet-value" style="--percent:${frac.toFixed(2)}%;--bar:${color}">
        <button data-action="include" data-value="${payload}" title="Filter for ${esc(name)}">${swatch ? `<span class="swatch" style="background:${color}"></span>` : ""}<span class="truncate">${esc(name)}</span><span class="facet-count">${count(v.hits)}</span></button>
        <button class="negate" data-action="exclude" data-value="${payload}" aria-label="Exclude ${esc(name)}" title="Exclude value">${icon("minus", 13)}</button></div>`;
          })
          .join("");
        const status = all
          ? '<span class="badge">' + (all.length === 25 ? "25+" : all.length) + "</span>"
          : "";
        const more =
          vs.length > shown.length || app.shown.has(k)
            ? action(
                "more-field",
                app.shown.has(k) ? "Show less" : "Show " + (vs.length - shown.length) + " more",
                "",
                k,
                "facet-more",
              )
            : "";
        const placeholder =
          all === undefined
            ? action("load-field", "Load frequent values", "list-filter", k, "facet-more")
            : '<span class="small">No values</span>';
        return `<div class="facet-block"><button class="facet-head" data-action="toggle-field" data-value="${esc(k)}" aria-expanded="${open}">${icon(open ? "chevron-down" : "chevron-right", 13)}<span class="truncate" title="${esc(k)}">${esc(k)}</span>${status}</button>${open ? `<div class="facet-values">${rows || placeholder}${more}</div>` : ""}</div>`;
      })
      .join("") ||
    `<div class="compact-empty">${filter ? "No matches" : "Fields appear here when logs arrive"}</div>`;
}
export function defaultColumns(rows = app.rows) {
  const fields = [...new Set(rows.slice(0, 60).flatMap((r) => Object.keys(r)))];
  if (!fields.includes("_msg") && !fields.includes("_stream")) return fields.slice(0, 16);
  const pick = (keys) => keys.find((k) => fields.includes(k));
  return [
    pick(["_time"]),
    pick(["severity_number", "level", "severity_text", "severity", "log.level", "status"]),
    pick(["service", "service.name", "app", "job", "host", "hostname", "source", "_SYSTEMD_UNIT"]),
    pick(["_msg", "message"]),
  ].filter(Boolean);
}
export function columns(rows) {
  const chosen = app.visible;
  if (!chosen.length || !chosen.some((k) => rows.some((r) => Object.hasOwn(r, k))))
    return defaultColumns(rows);
  return chosen;
}
const isLevel = (k) => ["level", "severity", "severity_text", "severity_number", "log.level"].includes(k);
function datesNeeded() {
  const range = displayedRange();
  return range
    ? fmtTime(range[0], "day") !== fmtTime(range[1] - 1, "day")
    : app.duration >= 86400 || !app.duration;
}
function fieldCell(row, k) {
  const value = Object.hasOwn(row, k) ? row[k] : "";
  if (k === "_time") {
    const prefix = datesNeeded() ? fmtTime(value, "md") + " " : "";
    const t = fmtTime(value);
    return `<td class="date" title="${esc(value)}">${esc(prefix + t.slice(0, 8))}<span>${esc(t.slice(8))}</span></td>`;
  }
  if (k === "severity_number") return `<td>${value ? severityBadge(row) : ""}</td>`;
  if (isLevel(k))
    return `<td>${value ? `<span class="level ${levelKind(value)}">${esc(value)}</span>` : ""}</td>`;
  const cls =
    k === "_msg" || k === "message"
      ? "message"
      : ["app", "service", "service.name", "job"].includes(k)
        ? "service"
        : "generic";
  const text = cls === "message" ? message(value) : esc(value);
  return `<td class="${cls}" title="${esc(String(value).slice(0, 512))}">${text}</td>`;
}
const getWidth = (k) =>
  Number(app.columnWidths[k]) ||
  (k === "_time"
    ? datesNeeded()
      ? 188
      : 134
    : isLevel(k)
      ? 91
      : ["app", "service", "service.name", "job"].includes(k)
        ? 136
        : 149);
export function fieldTags(row, i) {
  return `<div class="inline-fields">${fieldEntries(row)
    .map((pair) => {
      const [k, v, kind] = pair;
      const payload = JSON.stringify(pair);
      const key = kind === "label" ? "stream label" : "field";
      return `<span class="field-actions ${kind === "label" ? "stream-tag" : ""}">
      <button class="tag" title="Include ${key}" data-action="include" data-value="${esc(payload)}">${kind === "label" ? icon("layers", 12) : ""}<b>${esc(k)}</b> ${esc(String(v).slice(0, 180))}</button>
      ${tiny("exclude", "Exclude " + key + " " + k, "minus", payload)}${tiny("copy-value", "Copy " + k, "copy", v)}
    </span>`;
    })
    .join("")}${action("detail", "Inspect event", "arrow-up-right", i, "text-btn")}</div>`;
}
export function table(rows, ids) {
  const cols = columns(rows);
  const compact = cols.length > 4;
  let fixed = 34;
  const sizes = cols.map((k, i) => {
    if (i === cols.length - 1 && !app.columnWidths[k]) return "<col>";
    const width = Math.max(62, Math.min(1200, getWidth(k)));
    fixed += width;
    return `<col style="width:${width}px">`;
  });
  const headers = cols
    .map(
      (k) => `<th scope="col" draggable="true" data-key="${esc(k)}" title="${esc(k)} · Drag to reorder">
    <button data-action="sort" data-value="${esc(k)}">${esc(Object.hasOwn(title, k) ? title[k] : k)}${k === "_time" ? icon(app.ascending ? "arrow-up" : "arrow-down", 13) : ""}</button><span class="resize" data-resize="${esc(k)}"></span></th>`,
    )
    .join("");
  const html = rows
    .map((r, i) => {
      const id = ids ? ids[i] : i;
      const open = app.expandedRows?.has(id);
      return `<tr class="log-row ${open ? "expanded" : ""} ${id === app.selected ? "selected" : ""}" data-action="detail" data-value="${id}" tabindex="0" aria-label="Inspect event ${id + 1}"><td><button data-action="expand" class="expand" aria-label="Expand event ${id + 1}" aria-expanded="${!!open}" data-value="${id}">${icon(open ? "chevron-down" : "chevron-right", 14)}</button></td>${cols.map((k) => fieldCell(r, k)).join("")}</tr>${open ? `<tr class="expanded-detail"><td colspan="${cols.length + 1}">${fieldTags(r, id)}</td></tr>` : ""}`;
    })
    .join("");
  const full = fixed + (app.columnWidths[cols.at(-1)] ? 0 : compact ? 150 : 200);
  return `<table class="log-table" style="min-width:${full}px"><colgroup><col style="width:34px">${sizes.join("")}</colgroup><thead><tr><th scope="col"></th>${headers}</tr></thead><tbody>${html}</tbody></table>`;
}

export function resultControls() {
  const hidden = chartOnly();
  const toggle = $("#toggle-logs");
  toggle.hidden = !logView();
  const label = hidden ? "Show logs" : "Hide logs";
  toggle.title = label;
  toggle.setAttribute("aria-label", label);
  toggle.setAttribute("aria-expanded", String(!hidden));
  toggle.innerHTML = icon(hidden ? "eye" : "eye-off", 14) + "<span>" + label + "</span>";
  $(".results").classList.toggle("chart-only", hidden);
  $("#rows").hidden = $("#pagination").hidden = hidden;
  $("[data-action=export]").hidden = hidden;
  const grouped = app.view === "groups";
  const control = $("[data-action=row-group]");
  control.hidden = !grouped || hidden;
  control.innerHTML = `<span class="truncate">${esc(app.by || "No grouping")}</span>${icon("chevron-down", 12)}`;
  control.title = "Group rows by " + (app.by || "None");
  const columns = $("[data-action=columns]");
  columns.title = grouped ? "Configure group display" : "Configure columns";
  columns.setAttribute("aria-label", columns.title);
  for (const op of ["columns", "wrap"])
    $(`[data-action="${op}"]`).hidden = hidden || ["stats", "overview"].includes(app.view);
  $$(".result-head .views button").forEach((el) =>
    el.setAttribute("aria-pressed", String(el.dataset.value === app.view)),
  );
  $("[data-action=wrap]").setAttribute("aria-pressed", String(app.wrap));
}
export function renderRows(reset = false) {
  resultControls();
  if (chartOnly()) return;
  const root = $("#rows");
  root.classList.toggle("wrap", app.wrap);
  refreshPicker(fieldList());
  const scroll = reset ? 0 : root.scrollTop;
  if (app.view === "overview") renderOverview(root);
  else if (app.view === "stats") renderStats();
  else if (!app.rows.length) {
    const canConnect =
      !app.sample && !app.filters.length && app.query === "*" && app.page === 0 && app.workspace?.insert;
    const onboarding = canConnect && app.workspace?.storage?.Rows === 0;
    const header = app.live
      ? "Listening for events"
      : onboarding
        ? "Connect your first log source"
        : "No matching events";
    const text = app.live
      ? "Incoming logs will appear here as they arrive."
      : onboarding
        ? "Send JSON lines or connect an existing collector. Explore an isolated sample before writing to your workspace."
        : "Try a wider time range or clear the current filters.";
    const controls = app.live
      ? action("live", "Stop live tail", "square")
      : onboarding
        ? action("sources", "Connect source", "plug", "", "btn primary") +
          (app.workspace.sample ? action("sample", "Try sample data", "play") : "")
        : action("reset", "Reset search", "rotate-ccw") +
          (canConnect ? action("sources", "Connect source", "plug") : "");
    root.innerHTML = `<div class="empty">${icon(app.live ? "radio" : onboarding ? "plug" : "search-x", 30)}<h2>${header}</h2><p>${text}</p><div class="inline">${controls}</div></div>`;
  } else if (app.view === "json")
    root.innerHTML = `<div class="json-list">${app.rows.map((r, i) => `<pre data-action="detail" data-value="${i}" tabindex="0">${pretty(r)}</pre>`).join("")}</div>`;
  else if (app.view === "groups") renderGroups(root, fieldTags);
  else root.innerHTML = table(app.rows);
  root.scrollTop = scroll;
  pagination();
}
export function pagination() {
  if (chartOnly()) return;
  const n = app.rows.length,
    offset = app.page * app.limit;
  const footer = $("#pagination");
  if (app.view === "overview") {
    footer.innerHTML = overviewCaption();
    return;
  }
  if (app.view === "stats") {
    footer.innerHTML = `<span class="truncate" title="${esc(app.statsQuery || "")}">${count(app.statsRows?.length)} series · ${esc(app.statsQuery || "")}</span>`;
    return;
  }
  const pipeline = splitQuery(app.query).pipes.length > 0;
  const showTotal = !pipeline && app.total !== null && !app.live;
  footer.innerHTML = `<span>${app.live ? "Live · " : ""}${n ? count(offset + 1) + "–" + count(offset + n) : "0"}${showTotal ? " of " + count(app.total) : ""} ${pipeline ? "rows" : "events"}</span>
  <button class="page-size" data-action="page-size">${app.limit} per page ${icon("chevron-down", 13)}</button>
  <button class="icon-btn" data-action="prev" aria-label="Previous page" ${app.page === 0 || app.live ? "disabled" : ""}>${icon("chevron-left", 16)}</button>
  <button class="icon-btn" data-action="next" aria-label="Next page" ${!app.hasMore || app.live ? "disabled" : ""}>${icon("chevron-right", 16)}</button>`;
}
export function bindTable(updateUrl) {
  const root = $("#rows");
  let dragging = "";
  root.addEventListener("dragstart", (e) => {
    const head = e.target.closest("[data-key]");
    if (head) {
      dragging = head.dataset.key;
      e.dataTransfer.setData("text/plain", dragging);
    }
  });
  root.addEventListener("dragover", (e) => {
    if (dragging && e.target.closest("[data-key]")) e.preventDefault();
  });
  root.addEventListener("drop", (e) => {
    const to = e.target.closest("[data-key]")?.dataset.key;
    const cols = columns(app.rows);
    if (!to || !dragging || !cols.includes(dragging) || !cols.includes(to)) return;
    e.preventDefault();
    cols.splice(cols.indexOf(to), 0, cols.splice(cols.indexOf(dragging), 1)[0]);
    app.visible = cols;
    saveView("columns");
    updateUrl();
    renderRows();
    dragging = "";
  });
  root.addEventListener("dragend", () => (dragging = ""));
  root.addEventListener("pointerdown", (e) => {
    const key = e.target.dataset.resize;
    if (!key) return;
    e.preventDefault();
    const th = e.target.closest("th"),
      col = th.closest("table").querySelectorAll("col")[th.cellIndex];
    const width = th.offsetWidth,
      start = e.clientX;
    const move = (e) => {
      const n = Math.max(65, Math.min(960, width + e.clientX - start));
      col.style.width = n + "px";
      app.columnWidths[key] = n;
    };
    const stop = () => {
      window.removeEventListener("pointermove", move);
      window.removeEventListener("pointerup", stop);
      saveView("columns");
      updateUrl();
      renderRows();
    };
    window.addEventListener("pointermove", move);
    window.addEventListener("pointerup", stop);
  });
}

function renderStreams(node, filter) {
  const source = app.live ? app.tail : app.request;
  const input = fullQuery();
  const base = input.slice(0, splitQuery(input).pipes[0]?.start).trim() || "*";
  const key = JSON.stringify([scope(), app.bounds, base, filter]);
  if (app.streamQuery?.key === key && app.streamQuery.source === source) {
    if (app.streamQuery.html) node.innerHTML = app.streamQuery.html;
    return app.streamQuery.pending;
  }
  app.streamQuery?.controller.abort();
  clearTimeout(app.timers.streams);
  const controller = new AbortController(),
    state = (app.streamQuery = { controller, source, key });
  source?.signal.addEventListener("abort", () => controller.abort(), {
    once: true,
    signal: controller.signal,
  });
  const finish = (html) => {
    if (controller.signal.aborted || state !== app.streamQuery) return;
    state.html = html;
    if (app.sidebar === "streams") node.innerHTML = html;
  };
  node.innerHTML = skeleton();
  state.pending = new Promise((resolve) => {
    controller.signal.addEventListener("abort", resolve, { once: true });
    app.timers.streams = setTimeout(async () => {
      try {
        const find = filter
          ? "copy _stream as __ov_labels | __ov_labels:~" +
            JSON.stringify("(?i)" + filter.replace(/[.*+?^{}()|[\]\\$]/g, "\\$&")) +
            " | "
          : "";
        // Include the ID when enumerating streams. A label conjunction also
        // matches supersets and {} alone never selects an unlabelled stream.
        // Use an instant aggregation so the picker also works without row reads.
        const query = addStage(
          base,
          find + "stats by (_stream,_stream_id) count() hits | sort by (hits desc) limit 301",
        );
        const response = await data("stats_query", { query, ...app.bounds }, controller.signal);
        const rows = response.data.result.map(({ metric, value }) => ({ ...metric, hits: value[1] }));
        const html = rows
          .slice(0, 300)
          .map(
            (s) =>
              `<button class="stream-selector" data-action="stream" data-value="${esc(JSON.stringify(["_stream", s._stream, "stream", s._stream_id]))}">${esc(s._stream || "(unlabelled)")}<span>${count(s.hits)} events</span></button>`,
          )
          .join("");
        finish(
          html
            ? html +
                (rows.length > 300
                  ? '<div class="compact-empty">Showing the 300 busiest streams. Refine the search for more.</div>'
                  : "")
            : '<div class="compact-empty">No matching streams</div>',
        );
      } catch (e) {
        if (!controller.signal.aborted) finish(`<div class="compact-empty">${esc(e.message)}</div>`);
      } finally {
        resolve();
      }
    }, filter ? 160 : 0);
  });
  return state.pending;
}
