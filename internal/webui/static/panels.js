import { fieldEntries, streamChips } from "./labels.js";
import { sourcePage } from "./sources.js";
import {
  $,
  $$,
  app,
  esc,
  icon,
  action,
  tiny,
  count,
  size,
  fmtTime,
  quoteField,
  eq,
  pretty,
  modal,
  toast,
  save,
  read,
  scope,
  endpoint,
  rowData,
  fullQuery,
  queryTime,
  ranges,
} from "./ui.js";
import { rulesPage } from "./rules.js";
import { message } from "./messages.js";

export const snippets = [
  ["Match every event", "*"],
  ["Errors by service", "level:error | stats by (service) count() as errors | sort by (errors desc)"],
  ["Slow requests", "duration_ms:>500 | fields _time, service, duration_ms, _msg"],
  ["Search message text", 'i(timeout) OR i("timed out")'],
  ["Most active streams", "* | top 10 (_stream)"],
  ["Tail latency by route", "* | stats by (route) quantile(0.95, duration_ms) as p95"],
  ["Extract structured fields", "* | unpack_json | fields _time, _msg, level, service"],
  ["Count every minute", "* | stats by (_time:1m) count() as events"],
  ["Find common errors", "level:error | collapse_nums | top 10 (_msg)"],
  ["Inspect query cost", "* | query_stats"],
];
export function showExamples() {
  modal(
    "Query examples",
    `<p class="muted">Select a query to run it. Examples with service and duration fields work in the sample workspace.</p><div class="example-list">${snippets.map(([label, q]) => `<button data-action="example" data-value="${esc(q)}"><strong>${esc(label)}</strong><code>${esc(q)}</code></button>`).join("")}</div>`,
    action("open-translator", "Translate LogQL or SQL", "square-terminal"),
    "wide",
  );
}
export function showHelp() {
  modal(
    "Explorer shortcuts",
    `<div class="shortcuts">${[
      ["Run query", "⌘ / Ctrl + Enter"],
      ["Focus query", "Q"],
      ["Show suggestions", "Ctrl + Space"],
      ["Select suggestion", "↑ / ↓ + Tab"],
      ["New line", "Shift + Enter"],
      ["Format query", "Alt + Shift + F"],
      ["Find a field", "/"],
      ["Save query", "⌘ / Ctrl + S"],
      ["Toggle line comment", "⌘ / Ctrl + /"],
      ["Previous or next event", "↑ / ↓"],
      ["Close panel", "Esc"],
      ["Show shortcuts", "?"],
    ]
      .map(([l, k]) => `<div><span>${l}</span><kbd>${k}</kbd></div>`)
      .join(
        "",
      )}</div><p class="muted">Click a bar to zoom to that interval or drag across several bars. Shift-drag or press the arrow keys on a focused chart to pan. Pinch or press + and − to zoom. Toggle a series in the legend, Shift-click to filter or right-click for actions. Drag column headings to reorder and edges to resize.</p>`,
    action("syntax", "Query examples", "book-open", "", "btn primary"),
  );
}
export function tenantPanel() {
  const [a, p] = app.tenant.split(":");
  modal(
    "Workspace",
    `<p class="muted">Choose the tenant for queries, live tail and exports.</p>
   <div class="field-pair"><label>Account ID<input id="account-input" inputmode="numeric" value="${esc(a)}"></label><label>Project ID<input id="project-input" inputmode="numeric" value="${esc(p)}"></label></div>
   <div id="tenant-list"></div>
   ${app.workspace?.sample ? `<div class="sample-info">${icon("layers", 19)}<div><strong>Sample workspace</strong><p>Explore a synthetic checkout incident. Events are stored in a separate temporary database.</p></div>${action("sample", app.sample ? "Active" : "Open", app.sample ? "check" : "arrow-right")}</div>` : ""}`,
    action("dismiss", "Cancel") + action("apply-tenant", "Use tenant", "check", "", "btn primary"),
  );
  if (app.pinnedTenant) {
    $("#account-input").disabled = true;
    $("#project-input").disabled = true;
  } else if (app.workspace?.admin)
    fetch(endpoint("select/tenant_ids"))
      .then((r) => (r.ok ? r.json() : []))
      .then((ids) => {
        const list = $("#tenant-list");
        if (!list || !ids?.length) return;
        list.innerHTML = `<p class="small">Tenants with data</p><div class="pills">${ids
          .slice(0, 40)
          .map((x) =>
            action(
              "tenant-choice",
              x.account_id + ":" + x.project_id,
              "database",
              x.account_id + ":" + x.project_id,
              "tag",
            ),
          )
          .join("")}</div>`;
      })
      .catch(() => {});
}
export function savePanel(draft) {
  const query = fullQuery(draft.trim() || "*").trim();
  const existing = app.saved.find((x) => x.scope === scope() && x.query === query);
  modal(
    existing ? "Edit saved query" : "Save query",
    `<label>Query name<input id="saved-name" maxlength="100" placeholder="e.g. Failed checkouts" value="${esc(existing?.name || "")}"></label><pre>${esc(query)}</pre><p class="small">Saved locally in this browser for ${esc(app.sample ? "the sample workspace" : "tenant " + app.tenant)}.</p>`,
    action("dismiss", "Cancel") + action("confirm-save", "Save query", "bookmark", query, "btn primary"),
  );
}
function readHistory() {
  return read("history." + scope(), []);
}
export function pushHistory(q) {
  if (!q || q === "*") return;
  const history = [{ q, t: Date.now() }, ...readHistory().filter((x) => x.q !== q)].slice(0, 50);
  save("history." + scope(), history);
}
export function showHistory() {
  const history = readHistory();
  modal(
    "Query history",
    history.length
      ? `<div class="example-list">${history.map((x) => `<button data-action="example" data-value="${esc(x.q)}"><span class="muted small">${esc(fmtTime(x.t, "long"))}</span><code>${esc(x.q)}</code></button>`).join("")}</div>`
      : '<p class="muted">Run a search to see it here. History is kept locally for the current tenant.</p>',
    history.length ? action("clear-history", "Clear history", "trash-2") : "",
    "wide",
  );
}

export function closeDetails() {
  $("#drawer").hidden = true;
  $("#scrim").hidden = true;
  $(".log-row.selected")?.classList.remove("selected");
  if (app.previousFocus?.isConnected) app.previousFocus.focus({ preventScroll: true });
  app.selected = null;
  app.previousFocus = null;
  app.contextAbort?.abort();
}
export function detail(index, tab = "fields") {
  const row = app.rows[index];
  if (!row) return;
  if (app.live && !app.livePaused) app.livePaused = true;
  if (app.selected === null) app.previousFocus = document.activeElement;
  app.selected = index;
  $$(".log-row").forEach((el) => el.classList.toggle("selected", +el.dataset.value === index));
  const drawer = $("#drawer");
  drawer.hidden = false;
  $("#scrim").hidden = false;
  const trace = row.trace_id || row.trace || row["trace.id"];
  const traceField = row.trace_id ? "trace_id" : row.trace ? "trace" : "trace.id";
  drawer.innerHTML = `<div class="detail-head"><h2>Event details</h2><span class="grow"></span><span class="small">${index + 1} of ${app.rows.length}</span>
      ${tiny("detail-prev", "Previous event", "chevron-up")}${tiny("detail-next", "Next event", "chevron-down")}<span class="divider"></span>${tiny("detail-close", "Close details", "x")}</div>
    <div class="detail-scroll scroll-area"><div class="detail-body">
      <div class="inline"><span class="mono small">${esc(row._time || "Query result")}</span><span class="grow"></span>${tiny("copy-event", "Copy event as JSON", "copy")}</div>
      ${row._msg ? `<pre class="detail-message">${message(row._msg)}</pre>` : ""}
      <div class="inline detail-actions">
        ${trace ? action("include", "Trace events", "git-branch", JSON.stringify([traceField, trace])) : ""}
        ${row._stream_id ? action("include", "Same stream", "layers", JSON.stringify(["_stream_id", row._stream_id])) : ""}
        ${row._msg ? action("copy-msg", "Copy message", "clipboard") : ""}
      </div></div>
      <div class="detail-tabs views">${[["fields", "Fields"], ["json", "JSON"], ...(row._stream_id && row._time ? [["context", "Surrounding logs"]] : [])].map(([k, l]) => `<button aria-pressed="${tab === k}" data-action="detail-tab" data-value="${k}">${l}</button>`).join("")}</div>
      <div class="detail-body" id="detail-data"></div>
    </div>`;
  $("[data-action=detail-prev]").disabled = index === 0;
  $("[data-action=detail-next]").disabled = index === app.rows.length - 1;
  drawer.focus({ preventScroll: true });
  const body = $("#detail-data");
  if (tab === "json") {
    body.innerHTML = `<pre>${pretty(row)}</pre>`;
    return;
  }
  if (tab === "context") {
    surrounding(row, body);
    return;
  }
  body.innerHTML = `<div class="filter-search">${icon("search", 14)}<input placeholder="Find a field or value…" aria-label="Find a field or value" id="detail-search"></div><div class="detail-fields">${fieldEntries(
    row,
  )
    .sort(([a, , x], [b, , y]) => Number(y === "label") - Number(x === "label") || a.localeCompare(b))
    .map((entry) => {
      const [k, v, kind] = entry;
      const pair = JSON.stringify(entry);
      const label = kind === "label";
      return `<div class="detail-field ${label ? "stream-field" : ""}"><strong>${label ? '<span title="Stream label">' + icon("layers", 12) + "</span> " : ""}${esc(k)}</strong><span>${esc(v)}</span><div class="inline">${tiny("include", "Include this value", "plus", pair)}${tiny("exclude", "Exclude this value", "minus", pair)}${tiny("copy-value", "Copy value", "copy", v)}</div></div>`;
    })
    .join("")}</div>`;
  $("#detail-search").oninput = (e) =>
    $$(".detail-field", body).forEach(
      (item) => (item.hidden = !item.textContent.toLowerCase().includes(e.target.value.toLowerCase())),
    );
}
async function surrounding(row, body) {
  app.contextAbort?.abort();
  const ctrl = (app.contextAbort = new AbortController());
  body.innerHTML = '<p class="muted">Reading nearby events…</p>';
  try {
    const query = `_stream_id:${JSON.stringify(row._stream_id)} _time:${JSON.stringify(row._time)} | stream_context before 8 after 8 time_window 1h`;
    const data = await rowData({ query }, ctrl.signal);
    if (!body.isConnected) return;
    body.innerHTML =
      `<div class="context-labels">${streamChips(row)}</div>` +
      (data
        .map(
          (r) =>
            `<div class="context-row ${row._time === r._time ? "focus" : ""}"><span>${esc(fmtTime(r._time))}</span><p>${message(r._msg)}</p></div>`,
        )
        .join("") || "<p>No events in this stream for the selected interval.</p>");
  } catch (e) {
    if (e.name !== "AbortError") body.textContent = e.message;
  }
}
function savedPage() {
  const saved = app.saved.filter((x) => x.scope === scope());
  return `<div class="page-heading"><div><h1>Saved queries</h1><p>Local to this browser · ${esc(app.sample ? "Sample workspace" : "Tenant " + app.tenant)}</p></div>${action("history", "Query history", "history")}</div>
    <div class="page-list card">${
      saved
        .map(
          (x) =>
            `<div class="saved-row"><button data-action="example" data-value="${esc(x.query)}">${icon("bookmark", 18)}<div><strong>${esc(x.name)}</strong><code>${esc(x.query)}</code></div></button>${tiny("delete-saved", "Remove saved query", "trash-2", JSON.stringify([x.scope, x.query]))}</div>`,
        )
        .join("") ||
      `<div class="empty">${icon("bookmark", 27)}<h2>No saved queries yet</h2><p>Use the bookmark beside Run query to keep a search here.</p>${action("explore", "Open explorer", "arrow-right")}</div>`
    }</div>`;
}
export function storagePage() {
  const w = app.workspace,
    st = w?.storage;
  if (w?.nodes) return nodesPage(w.nodes);
  if (!st)
    return `<div class="page-heading"><h1>Storage</h1></div><section class="card prose">Storage details are available on authorized storage nodes.</section>`;
  const stats = [
    ["Stored events", count(st.Rows), "rows-3"],
    ["Data on disk", size(st.Bytes), "database"],
    ["Free disk space", size(st.FreeBytes), "hard-drive"],
    ["Daily partitions", st.Partitions.length, "layers"],
  ];
  const active = Object.entries(w.sources || {});
  return `<div class="page-heading"><div><h1>Storage</h1><p>Whole server · Sample workspace excluded · Open VLogs ${esc(w.version)}</p></div>${action("refresh-status", "Refresh", "refresh-cw")}</div>
    <div class="metric-grid">${stats.map(([k, v, ico]) => `<div class="card"><span>${icon(ico)} ${k}</span><strong>${v}</strong></div>`).join("")}</div>
    <section class="card prose"><div class="inline"><h2>Storage health</h2><span class="grow"></span><span class="health">${st.ReadOnly ? "Read only" : "Writable"}</span></div><div class="disk-bar"><i style="width:${Math.max(0, Math.min(100, 100 * (1 - st.FreeBytes / st.DiskBytes)))}%"></i></div>
      <p>${size(st.DiskBytes - st.FreeBytes)} used of ${size(st.DiskBytes)} on this filesystem</p>
      ${st.Buffered ? '<div class="source-warning">Buffered writes · A crash can lose acknowledged events that have not yet been flushed.</div>' : "<p>Durable writes · The write log is synced before acknowledgment.</p>"}
      <p>${count(st.Parts)} immutable parts · ${count(st.Pending)} pending events · ${count(st.Subscribers)} live subscriptions</p>
      <p>${count(st.Expired)} events outside retention · ${count(st.Future)} future events dropped · ${count(st.FailedFlushes)} failed flushes</p>
      ${st.LastError ? `<pre>${esc(st.LastError)}</pre>` : ""}
      <div class="pills">${action("flush", "Flush to disk", "database")}${action("snapshot", "Create snapshot", "database-backup")}${action("snapshots", "View snapshots", "folder")}</div>
    </section>
    <section class="card prose"><h2>Active partitions</h2><div class="pills">${st.Partitions.map((d) => `<span class="tag">${esc(d)}</span>`).join("") || '<span class="small">No data yet</span>'}</div></section>
    <section class="card prose"><h2>Ingestion since startup</h2>${active.length ? `<table class="ops-table"><thead><tr><th>Source</th><th>Accepted</th><th>Invalid</th><th>Failed</th></tr></thead><tbody>${active.map(([k, v]) => `<tr><td>${esc(k)}</td><td>${count(v.Ingested)}</td><td>${count(v.Invalid)}</td><td>${count(v.Failures)}</td></tr>`).join("")}</tbody></table>` : "<p>No external submissions yet</p>"}</section>`;
}
export async function getWorkspace() {
  try {
    const r = await fetch(endpoint("api/workspace"), { cache: "no-store" });
    if (!r.ok) throw Error("Cannot reach server");
    const workspace = await r.json();
    $("#connection").className = "connection subtle ok";
    $("#connection").innerHTML = '<span class="dot"></span><span>Connected</span>';
    return workspace;
  } catch {
    $("#connection").className = "connection subtle error";
    $("#connection").innerHTML = '<span class="dot"></span><span>Offline</span>';
  }
}
export async function routePage() {
  const name = location.hash.slice(1);
  const page = ["sources", "saved", "alerts", "storage"].includes(name) ? name : "explore";
  $$("[data-nav]").forEach((a) => a.classList.toggle("active", a.dataset.nav === page));
  $("#other").hidden = page === "explore";
  $("#explorer").hidden = page !== "explore";
  const root = $("#other");
  if (page === "explore") {
    document.title = "Log explorer · Open VLogs";
    return true;
  }
  const html =
    page === "alerts"
      ? await rulesPage()
      : page === "saved"
        ? savedPage()
        : page === "storage"
          ? storagePage()
          : sourcePage();
  if (location.hash.slice(1) !== name) return false;
  root.innerHTML = html;
  document.title = ($("h1", root)?.textContent || "Workspace") + " · Open VLogs";
  return false;
}

function nodesPage(nodes) {
  const sum = (k) => count(nodes.reduce((n, row) => n + row[k], 0));
  const stats = [
    ["Storage nodes", count(nodes.length), "database"],
    ["Events inserted", sum("Inserted"), "rows-3"],
    ["Rerouted events", sum("Rerouted"), "send"],
    ["Request failures", sum("Failures"), "circle-alert"],
  ];
  const rows = nodes
    .map(
      (n) => `<tr>
    <td><code>${esc(n.Address)}</code></td>
    <td><span class="health ${esc(n.State)}">${esc(n.State)}</span></td>
    <td>${n.LastOK ? esc(fmtTime(n.LastOK * 1000, "long")) : "—"}</td>
    <td>${count(n.Active)}</td><td>${count(n.Read)}</td><td>${count(n.Inserted)}</td>
    <td>${count(n.Rerouted)}</td><td>${count(n.Failures)}</td>
  </tr>`,
    )
    .join("");
  return `<div class="page-heading"><div><h1>Storage</h1><p>Cluster frontend · Counters since startup</p></div>${action("probe", "Check nodes", "refresh-cw")}</div>
    <div class="metric-grid">${stats.map(([k, v, ico]) => `<div class="card"><span>${icon(ico)} ${k}</span><strong>${v}</strong></div>`).join("")}</div>
    <section class="card prose"><h2>Storage connections</h2>
      <p>Status reflects the last observed request. Select Check nodes for a live connection test.</p>
      <div class="ops-scroll"><table class="ops-table">
      <thead><tr><th>Endpoint</th><th>Status</th><th>Last success</th><th>Active</th><th>Rows read</th><th>Inserted</th><th>Rerouted</th><th>Failures</th></tr></thead>
      <tbody>${rows}</tbody></table></div>
      <div class="pills">${action("flush", "Flush all nodes", "database")}</div>
    </section>
    <section class="card prose"><h2>Partial responses</h2><p>By default a missing node fails a query. Prefix a query with <code>options(allow_partial_response=true)</code> to include results from responding nodes. Missing events can change counts, rates and percentiles.</p></section>`;
}
