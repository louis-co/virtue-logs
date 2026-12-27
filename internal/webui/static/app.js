import {
  customTime,
  zonePanel,
  resolveBounds,
  timeHeading,
  readCustomTime,
  setZone,
  manualRange,
} from "./time-controls.js";
import {
  groupPicker,
  columnsPanel,
  applyColumns,
  moveColumn,
  loadView,
  saveView,
  rememberField,
  topPanel,
  chooseTop,
} from "./presentation.js";
import { fieldFilter, selectFilter, clearLabels, refreshLabels, labelAction } from "./labels.js";
import { vmuiBookmark } from "./vmui.js";
import { fetchOverview } from "./overview.js";
import { settingsPanel, saveSettings, setIcon, setSize, sizePanel } from "./settings.js";
import { resetProgress, timedOut } from "./volume.js";
import { exportMenu, exportOptions, exportRows, copyResults } from "./exports.js";
import { sourcePanel, sendSource } from "./sources.js";
import { bindStats, clearStats, statsAction } from "./stats.js";
import { bindEditor } from "./editor.js";
import { hasStats, addStage, splitQuery } from "./syntax.js";
import {
  $,
  $$,
  app,
  esc,
  icon,
  count,
  save,
  scope,
  logView,
  chartOnly,
  ranges,
  quoteField,
  action,
  item,
  endpoint,
  post,
  data,
  rowData,
  queryTime,
  bucketOffset,
  queryLink,
  fullQuery,
  menu,
  closeMenu,
  modal,
  notice,
  toast,
  copy,
  download,
  skeleton,
} from "./ui.js";
import { rulesAction } from "./rules.js";
import { openTranslator } from "./translate.js";
import { drawChart, bindChart, fetchHits, stepSeconds, steps, stepLabel } from "./chart.js";
import {
  defaultColumns,
  fieldList,
  fetchFields,
  renderFields,
  renderRows,
  resultControls,
  pagination,
  bindTable,
} from "./results.js";
import {
  showHelp,
  showExamples,
  tenantPanel,
  savePanel,
  pushHistory,
  showHistory,
  closeDetails,
  detail,
  getWorkspace,
  routePage as renderPage,
} from "./panels.js";

const query = $("#query"),
  dialog = $("#dialog"),
  popup = $("#popover"),
  editor = bindEditor(query, fieldList);
function controls() {
  resultControls();
  for (const op of ["save", "link"]) $(`[data-action="${op}"]`).disabled = app.verifyingTenant;
  // Progressive results may be visible before their tenant is committed.
  // Keep the editor, Cancel and Show logs usable, but don't let values from
  // these regions enter a replacement search or a local preference.
  const pending = !!app.provisionalTenant;
  for (const node of $$("#facets, #volume, #rows, #pagination, #drawer")) node.inert = pending;
  for (const op of ["history", "columns", "row-group"]) $(`[data-action="${op}"]`).disabled = pending;
  $("[data-action=export]").disabled = !app.lastRun;
  const ws = $("#workspace");
  ws.classList.toggle("sample", app.sample);
  ws.innerHTML =
    icon(app.sample ? "layers" : "database", 13) +
    esc(app.sample ? "Sample data" : "Tenant " + app.tenant) +
    icon("chevron-down", 13);
  ws.title = pending
    ? "Waiting for the server to confirm the tenant"
    : app.sample
      ? "Viewing synthetic data in an isolated workspace"
      : "Switch tenant";
  timeHeading();
  $("#live").classList.toggle("active", app.live);
  $("#live").innerHTML =
    icon(app.live ? "square" : "radio", 16) +
    "<span>" +
    (app.live ? "Stop tail" : "Live tail") +
    "</span>";
  $("#live").setAttribute("aria-pressed", String(app.live));
  $("#toggle-theme").innerHTML = icon(
    document.documentElement.dataset.theme === "dark" ? "sun" : "moon",
    18,
  );
  const run = $("#run");
  run.classList.toggle("loading", app.busy);
  run.innerHTML =
    icon(app.busy ? "loader-circle" : "play", 14) +
    "<span>" +
    (app.busy ? "Cancel" : "Run query") +
    "</span><kbd>" +
    (navigator.platform.includes("Mac") ? "⌘" : "Ctrl") +
    " ↵</kbd>";
  run.setAttribute("aria-label", app.busy ? "Cancel query" : "Run query");
  const auto = $("[data-action=auto]");
  auto.classList.toggle("active", !!app.auto);
  auto.title = app.auto ? "Auto refresh every " + app.auto + "s" : "Auto refresh";
  document.documentElement.style.setProperty("--row", app.dense ? "30px" : "37px");
  $("[data-action=save]").classList.toggle(
    "active",
    app.saved.some((x) => x.scope === scope() && x.query === fullQuery().trim()),
  );
  const pills = $("#pills");
  pills.hidden = !(app.filters.length || app.timeHistory.length || app.auto);
  pills.innerHTML =
    (app.timeHistory.length ? action("undo-zoom", "Zoom out", "zoom-out", "", "text-btn") : "") +
    app.filters
      .map(
        (f, i) =>
          `<button class="pill ${f.stream ? "stream-tag" : ""}" data-action="unfilter" data-value="${i}" title="${esc(f.expression)}">${f.stream ? icon("layers", 13) : ""}<span>${esc(f.label)}</span>${icon("x", 12)}</button>`,
      )
      .join("") +
    (app.filters.length > 1 ? action("clear-filters", "Clear filters", "", "", "text-btn") : "") +
    (app.auto
      ? action("set-auto", "Refreshing every " + app.auto + "s", "refresh-cw", 0, "text-btn")
      : "");
}
function setQuery(q) {
  query.value = q;
  app.query = q;
  editor.resize();
}
function addFilter(filter) {
  selectFilter(filter);
  if (!$("#drawer").hidden) closeDetails();
  document.body.classList.remove("mobile-filters");
  $("#scrim").hidden = true;
  run();
}
let activeSearch = location.search;
let linkedView = new URLSearchParams(activeSearch);
// The URL shares the effective tenant. Only this history entry should also
// remember the selection beneath a pin, including an explicit incoming link.
let temporaryTenant = false;
const pinnedEntry =
  history.state?.pin === linkedView.get("tenant") && /^\d+:\d+$/.test(history.state?.selection)
    ? history.state
    : null;
if (pinnedEntry && !app.sample) {
  app.selectedTenant = pinnedEntry.selection;
  temporaryTenant = pinnedEntry.temporary;
}
function replaceLink(link) {
  const pin = app.sample ? null : app.pinnedTenant;
  const state = pin ? { pin, selection: app.selectedTenant, temporary: temporaryTenant } : null;
  if (
    location.href !== String(link) ||
    pin !== (history.state?.pin ?? null) ||
    (pin && history.state.selection !== app.selectedTenant)
  )
    history.replaceState(state, "", link);
  activeSearch = location.search;
}
function updateUrl() {
  if (!$("#explorer").hidden && !app.provisionalTenant) replaceLink(queryLink());
}
function zoom(start, end) {
  if (
    !Number.isSafeInteger(start) ||
    !Number.isSafeInteger(end) ||
    start >= end ||
    Math.max(Math.abs(start), Math.abs(end)) > 9223372036854
  )
    return;
  const {
    start: oldStart,
    end: oldEnd,
    duration,
    step,
    manualTimeFor,
    timeAnchor,
    rangeFromQuery,
    bounds,
  } = app;
  app.timeHistory.push({
    start: oldStart,
    end: oldEnd,
    duration,
    step,
    manualTimeFor,
    timeAnchor,
    rangeFromQuery,
    bounds,
  });
  if (app.timeHistory.length > 50) app.timeHistory.shift();
  manualRange();
  app.start = start;
  app.end = end;
  app.step = 0;
  run();
}
// Invalidate every result before even resolving the next time range.
// Keep per-workspace presentation choices across searches.
function clearResults() {
  closeMenu();
  if (!$("#drawer").hidden) closeDetails();
  $("#drawer").replaceChildren();
  if ($("#other").hidden) $("#other").replaceChildren();
  $("#tooltip").hidden = true;
  $("#tooltip").replaceChildren();
  $("#partial").hidden = true;
  app.streamQuery?.controller.abort();
  clearTimeout(app.timers.streams);
  $("#facet-list").replaceChildren();
  $("#rows").replaceChildren();
  $("#pagination").replaceChildren();
  $("#chart").replaceChildren();
  $("#chart").setAttribute("aria-label", "Log events over time");
  $("#legend").replaceChildren();
  $("#event-total").textContent = "";
  $("#cost").textContent = "";
  app.exporting?.abort();
  app.streamQuery = null;
  app.selected = null;
  app.lastRun = null;
  app.values.clear();
  app.fields = [];
  app.facets = [];
  app.statsRows = null;
  app.overview = null;
  app.statsQuery = "";
  app.statsScope = scope();
  app.hasMore = false;
  app.chart = null;
  app.chartStep = 0;
  editor.dismiss();
  app.rows = [];
  app.series = [];
  app.total = null;
  app.expandedRows = new Set();
}
function resetScopeData() {
  clearResults();
  clearLabels();
  clearStats();
  $("#find-field").value = "";
  loadView(linkedView);
  app.shown.clear();
  app.hiddenSeries.clear();
}
function settingsFromScope() {
  linkedView = new URLSearchParams();
  app.group = app.sample ? "level" : "";
  app.filters = [];
  app.bounds = null;
  resetScopeData();
}

// An immediate replacement read (e.g. Show logs) can reuse a provisional
// tenant, but cancellation without a successor must retire its data too.
function cancelRead({ replace = false, discard = false } = {}) {
  stopLive();
  app.request?.abort();
  app.busy = false;
  if (replace || (!discard && !app.provisionalTenant)) return;
  app.provisionalTenant = null;
  app.bounds = null;
  dialog.close();
  notice("");
  resetProgress();
  resetScopeData();
}

// Every child request (including split volumes and lazy pickers) belongs
// to one search. Check the headers before allowing any body to be consumed.
// A new search may be rewritten again, but a single search must agree.
function beginRead(live = false) {
  cancelRead({ replace: true });
  resetProgress();
  clearResults();
  const controller = new AbortController();
  if (live) app.tail = controller;
  else app.request = controller;
  let effective;
  let verified = false;
  app.verifyingTenant = true;
  function rejectRead(message) {
    cancelRead({ discard: true });
    app.volumeError = "Cannot verify the response workspace.";
    drawChart();
    autoRefresh(0);
    updateUrl();
    notice(message);
    return false;
  }
  app.acceptTenant = (tenant, authoritative) => {
    if (controller.signal.aborted) return false;
    if (
      !tenant ||
      (effective && tenant !== effective) ||
      (!app.sample && app.pinnedTenant && tenant !== app.pinnedTenant)
    ) {
      return rejectRead(
        tenant
          ? "Conflicting tenant headers. Results were cleared. Check the proxy and run again."
          : "Invalid AccountID, ProjectID or workspace response headers. Results were cleared.",
      );
    }
    effective = tenant;
    verified ||= authoritative;
    if (tenant !== scope()) {
      app.provisionalTenant = tenant === app.selectedTenant ? null : tenant;
      // Leave a workspace switch in progress alone. Dismiss panels that
      // might still show fields, event details or history from the old scope.
      if (!$("#account-input", dialog)) dialog.close();
      resetScopeData();
      controls();
      updateUrl();
    }
    return true;
  };
  controller.signal.addEventListener(
    "abort",
    () => {
      app.verifyingTenant = false;
      app.acceptTenant = null;
    },
    { once: true },
  );
  function commitTenant(historyQuery, params = null) {
    if (controller.signal.aborted) return false;
    if (!app.verifyingTenant) return true;
    // A superseded read cannot vouch for its replacement. In particular,
    // a headerless failure must not commit the abandoned read's rewrite.
    if (app.provisionalTenant && !verified)
      return rejectRead("No response confirmed the tenant change. Results were cleared.");
    app.verifyingTenant = false;
    // Only a completed read can supply parameters or data to an export.
    app.lastRun = effective ? params : null;
    effective ??= scope();
    if (app.provisionalTenant) {
      app.selectedTenant = effective;
      app.provisionalTenant = null;
      if (!temporaryTenant) save("tenant", effective);
      updateUrl();
    }
    if (verified && historyQuery) pushHistory(historyQuery.trim());
    return true;
  }
  return { controller, commitTenant };
}
function resetWorkspace(sample) {
  dialog.close();
  cancelRead({ replace: true });
  resetProgress();
  app.sample = sample;
  app.provisionalTenant = null;
  app.view = "logs";
  settingsFromScope();
  setQuery("*");
  resetTime();
  notice("");
  controls();
}
function setWorkspace(sample, tenant) {
  if (tenant && !app.pinnedTenant) {
    temporaryTenant = false;
    app.selectedTenant = tenant;
    save("tenant", tenant);
  }
  resetWorkspace(sample);
  if (location.hash === "#explore" || !location.hash) run();
  else location.hash = "explore";
}
let workspaceRequest = 0;
async function refreshWorkspace(initial = false) {
  const id = ++workspaceRequest;
  const workspace = await getWorkspace();
  if (!workspace || id !== workspaceRequest) return;
  const previousPin = initial ? pinnedEntry?.pin : app.pinnedTenant;
  app.workspace = workspace;
  if ((initial && !previousPin) || app.sample || previousPin === app.pinnedTenant) return;
  // A changed server pin invalidates even a completed read. Never replay
  // the old tenant's search or overwrite the user's saved tenant.
  resetWorkspace(false);
  const link = new URL(queryLink());
  link.hash = location.hash;
  replaceLink(link);
  if (!initial && (!location.hash || location.hash === "#explore")) await run({ record: false });
}
async function routePage() {
  const hash = location.hash;
  if (["#storage", "#alerts"].includes(hash)) await refreshWorkspace();
  if (location.hash !== hash) return false;
  return renderPage();
}
function resetTime() {
  app.start = app.end = app.step = 0;
  app.duration = 3600;
  app.timeHistory = [];
  app.rangeFromQuery = false;
  app.manualTimeFor = null;
  app.timeAnchor = null;
}

async function run({
  page = 0,
  record = true,
  keepTime = false,
  refresh = false,
  keepQuery = false,
} = {}) {
  if ($("#explorer").hidden) return;
  if (!keepQuery) {
    if (!query.value.trim()) setQuery("*");
    app.query = query.value.trim();
  }
  const { controller, commitTenant } = beginRead();
  const { signal } = controller;
  app.busy = true;
  app.page = page;
  const queryText = fullQuery();
  if (!keepTime) app.bounds = null;
  $("#rows").innerHTML = chartOnly() ? "" : skeleton();
  $("#facet-list").innerHTML = skeleton();
  notice("");
  controls();
  drawChart();
  const start = performance.now();
  if (!app.bounds) {
    try {
      const bounds = await resolveBounds(queryText, signal);
      if (signal.aborted) return;
      app.bounds = bounds;
    } catch (e) {
      if (signal.aborted) return;
      app.busy = false;
      if (!commitTenant(record ? queryText : null)) return;
      if (chartOnly()) app.volumeError = "Could not determine the time range.";
      else
        $("#rows").innerHTML =
          `<div class="empty"><h2>Could not determine the time range</h2>${action("syntax", "Query examples", "book-open")}</div>`;
      $("#pagination").replaceChildren();
      $("#facet-list").replaceChildren();
      $("#cost").textContent = "";
      notice(e.message);
      drawChart();
      controls();
      return;
    }
  }
  const params = { query: queryText, ...app.bounds };
  timeHeading();
  updateUrl();
  let mainError = false;
  const results = async () => {
    if (chartOnly()) return;
    if (app.view === "overview") {
      app.rows = [];
      await fetchOverview(params, signal, () => renderRows());
      if (signal.aborted) return;
      $("#cost").textContent = Math.round(performance.now() - start) + " ms";
      return;
    }
    if (app.view === "stats") {
      const agg = hasStats(params.query)
        ? params.query
        : addStage(
            params.query,
            `stats ${app.group ? "by (" + quoteField(app.group) + ") " : ""}count() as events`,
          );
      app.statsStep = stepSeconds();
      const resp = await data(
        "stats_query_range",
        {
          ...params,
          query: agg,
          step: app.statsStep + "s",
          offset: bucketOffset(),
          exact_time_range: 1,
        },
        signal,
      );
      if (signal.aborted) return;
      app.statsQuery = agg;
      app.statsScope = scope();
      app.statsRows = resp.data.result;
    } else {
      const rows = await rowData(
        {
          ...params,
          limit: app.limit + 1,
          offset: page * app.limit,
          sort_direction: app.ascending ? "asc" : "desc",
        },
        signal,
      );
      if (signal.aborted) return;
      app.hasMore = rows.length > app.limit;
      app.rows = rows.slice(0, app.limit);
    }
    $("#cost").textContent = Math.round(performance.now() - start) + " ms";
    renderRows(!refresh);
  };
  const main = results()
    .catch(async (e) => {
      if (signal.aborted || !timedOut(e) || ["overview", "stats"].includes(app.view)) throw e;
      $("#rows").innerHTML =
        '<div class="compact-empty" role="status">Log request timed out. Checking volume before trying once more…</div>';
      app.loadHits?.split();
      await graph;
      if (signal.aborted) return;
      return results();
    })
    .catch((e) => {
      if (signal.aborted) return;
      mainError = true;
      app.rows = [];
      app.statsRows = [];
      app.hasMore = false;
      $("#rows").innerHTML =
        `<div class="empty">${icon("circle-alert", 26)}<h2>Could not run query</h2><p>Check the message above or start with a working example.</p>${action("syntax", "Query examples", "book-open")}</div>`;
      $("#pagination").replaceChildren();
      $("#cost").textContent = "";
      notice(e.message);
    });
  const graph = chartRequest(params, signal).then(() => {
    if (!signal.aborted && !mainError) pagination();
  });
  const labels = refreshLabels(params, signal);
  const facets = fetchFields(params, signal).catch((e) => {
    if (!signal.aborted && app.sidebar === "fields")
      $("#facet-list").innerHTML = `<div class="compact-empty">${esc(e.message)}</div>`;
  });
  await Promise.all([main, graph, facets, labels]);
  if (commitTenant(record ? queryText : null, params)) {
    app.busy = false;
    if (app.view === "overview") pagination();
    controls();
  }
}
async function chartRequest(params, signal) {
  try {
    await fetchHits(params, signal);
  } catch (e) {
    if (signal.aborted) return;
    app.series = [];
    app.total = null;
    app.volumeError = e.message;
    app.chart = null;
    drawChart();
  }
}
function stopLive() {
  app.tail?.abort();
  app.tail = null;
  app.live = false;
  app.livePaused = false;
  clearInterval(app.timers.live);
}
async function live() {
  if (app.live) {
    cancelRead();
    updateUrl();
    controls();
    $("#cost").textContent = "Stopped";
    return;
  }
  const { controller: ctrl, commitTenant } = beginRead(true);
  app.query = query.value.trim() || "*";
  app.logsHidden = false;
  app.view = "logs";
  app.live = true;
  app.bounds = queryTime();
  const params = { query: fullQuery(), ...app.bounds };
  app.page = 0;
  notice("");
  controls();
  renderRows(true);
  updateUrl();
  $("#cost").textContent = "Connecting…";
  try {
    const res = await post(
      "tail",
      { query: fullQuery(), offset: "0s", start_offset: "20s", refresh_interval: "500ms" },
      ctrl.signal,
    );
    if (ctrl.signal.aborted) return;
    if (!commitTenant(null, params)) return;
    controls();
    const stream = res.body.pipeThrough(new TextDecoderStream()).getReader();
    let buffer = "",
      seen = 0,
      newRows = [];
    $("#cost").textContent = "Listening";
    app.timers.live = setInterval(() => {
      if (app.livePaused || !newRows.length) return;
      app.rows = [...newRows.reverse(), ...app.rows].slice(0, app.limit);
      newRows = [];
      $("#cost").textContent = count(seen) + " received";
      renderRows(true);
      if (!app.liveRefresh || Date.now() - app.liveRefresh > 5000) {
        app.liveRefresh = Date.now();
        const params = (app.lastRun = { query: fullQuery(), ...queryTime() });
        fetchHits(params, ctrl.signal).catch(() => {});
        fetchFields(params, ctrl.signal).catch(() => {});
      }
    }, 350);
    for (;;) {
      const { value, done } = await stream.read();
      if (done) break;
      const lines = (buffer + value).split("\n");
      buffer = lines.pop();
      for (const line of lines) {
        if (line) {
          newRows.push(JSON.parse(line));
          seen++;
        }
      }
      if (newRows.length > app.limit) newRows = newRows.slice(-app.limit);
    }
    if (!ctrl.signal.aborted) notice("The live connection closed. Start live tail again to reconnect.");
  } catch (e) {
    // A validated error response can confirm a rewrite just like a range
    // error. Superseded or conflicting requests cannot commit.
    if (commitTenant()) notice(e.message);
  } finally {
    if (app.tail === ctrl) {
      stopLive();
      controls();
    }
  }
}
function autoRefresh(n) {
  app.auto = n;
  clearInterval(app.timers.refresh);
  if (n)
    app.timers.refresh = setInterval(() => {
      if (!document.hidden && !app.busy && !app.live && !dialog.open && $("#drawer").hidden)
        run({ record: false, refresh: true, keepQuery: true });
    }, n * 1000);
  controls();
}
function setView(view) {
  if (app.view === view) return;
  const stats = [app.view, view].some((v) => v === "stats" || v === "overview");
  app.view = view;
  if (stats || app.live) {
    run({ record: false, keepTime: true });
    return;
  }
  updateUrl();
  renderRows(true);
}
function applyExample(q) {
  dialog.close();
  app.filters = [];
  app.view = "logs";
  setQuery(q);
  if ($("#explorer").hidden) location.hash = "explore";
  else run();
}
async function execAction(op, value, b, e) {
  if (op.startsWith("label-")) return labelAction(op, value);
  if (op.startsWith("stat-")) return statsAction(op, value, e);
  switch (op) {
    case "run":
      if (app.busy) {
        cancelRead();
        updateUrl();
        if (app.loadHits || app.total === null) {
          resetProgress();
          app.volumeError = "Chart cancelled";
          app.series = [];
          app.total = null;
          drawChart();
        }
        if (!app.rows.length && $("#rows .skeleton"))
          $("#rows").innerHTML = '<div class="compact-empty">Query cancelled</div>';
        app.busy = false;
        controls();
        return;
      }
      return run();
    case "refresh":
      return run({ record: false });
    case "live":
      return live();
    case "theme": {
      const theme = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
      document.documentElement.dataset.theme = theme;
      try {
        localStorage.setItem("open-vlogs.theme", theme);
      } catch {}
      controls();
      break;
    }
    case "settings":
      return settingsPanel();
    case "save-settings":
      saveSettings();
      controls();
      updateUrl();
      if (!$("#explorer").hidden) renderRows();
      break;
    case "help":
      return showHelp();
    case "navigation":
      return menu(
        b,
        ["explore", "saved", "sources", "alerts", "storage"]
          .map((x) => item("go", x[0].toUpperCase() + x.slice(1), x))
          .join("") +
          item("theme", "Change theme") +
          item("settings", "Explorer settings") +
          item("help", "Shortcuts"),
      );
    case "go":
      location.hash = value;
      break;
    case "connection": {
      const ok = app.workspace;
      return menu(
        b,
        `<div class="menu-copy"><strong>${ok ? "Open VLogs " + esc(ok.version) : "Disconnected"}</strong><p>${esc(location.host)}</p><p>${ok?.storage ? count(ok.storage.Rows) + " stored events" : esc(scope())}</p></div>` +
          item("refresh-status", "Check connection", "", "", "refresh-cw"),
      );
    }
    case "workspace":
      return tenantPanel();
    case "tenant-choice":
      return setWorkspace(false, value);
    case "apply-tenant": {
      const vals = [$("#account-input").value.trim(), $("#project-input").value.trim()];
      if (vals.some((x) => !/^\d{1,10}$/.test(x) || Number(x) > 4294967295)) {
        toast("Tenant IDs must be integers from 0 through 4294967295");
        return;
      }
      return setWorkspace(false, vals.map(Number).join(":"));
    }
    case "sample":
      return setWorkspace(true);
    case "time":
      return menu(
        b,
        Object.entries(ranges)
          .sort((a, b) => (Number(a[0]) || Infinity) - (Number(b[0]) || Infinity))
          .map(([s, label]) =>
            item(
              "set-range",
              label,
              s,
              !app.rangeFromQuery && app.start === app.end && app.duration === +s,
            ),
          )
          .join("") +
          "<hr>" +
          item("custom-time", "Custom range…", "", "", "calendar") +
          item("zone", "Time zone & query range…", "", "", "clock") +
          (app.manualTimeFor === app.query && app.followTime
            ? item("follow-range", "Follow query time", "", "", "braces")
            : "") +
          item("utc", app.zone === "UTC" ? "Use local time" : "Use UTC", "", "", "clock"),
      );
    case "custom-time":
      return customTime();
    case "apply-time": {
      const stamps = readCustomTime();
      if (stamps) zoom(...stamps);
      break;
    }
    case "zone":
      return zonePanel();
    case "choose-zone":
      $("#zone-name").value = value;
      $("#zone-name").oninput();
      break;
    case "utc":
    case "apply-zone": {
      const zone = op === "utc" ? (app.zone === "UTC" ? "local" : "UTC") : $("#zone-name").value.trim();
      const follow = op === "utc" ? app.followTime : $("#follow-time").checked;
      const keepTime = app.followTime === follow;
      if (!setZone(zone, follow)) break;
      controls();
      if (app.live) {
        renderRows();
        drawChart();
        return;
      }
      return run({ page: keepTime ? app.page : 0, record: false, keepTime });
    }
    case "follow-range":
      app.manualTimeFor = null;
      app.timeAnchor = null;
      return run({ record: false });
    case "set-range":
      resetTime();
      manualRange();
      app.timeAnchor = null;
      app.duration = +value;
      return run({ record: false });
    case "auto":
      return menu(
        b,
        [0, 5, 15, 30, 60, 120, 300]
          .map((s) =>
            item("set-auto", s ? "Every " + stepLabel(s) : "Auto refresh off", s, s === app.auto),
          )
          .join(""),
      );
    case "set-auto":
      autoRefresh(+value);
      break;
    case "undo-zoom":
      if (!app.timeHistory.length) return;
      Object.assign(app, app.timeHistory.pop());
      return run({ record: false, keepTime: true });
    case "syntax":
      return showExamples();
    case "open-translator":
      return openTranslator(applyExample);
    case "example":
      return applyExample(value);
    case "history":
      return showHistory();
    case "clear-history":
      save("history." + scope(), []);
      dialog.close();
      break;
    case "save":
      return savePanel(query.value);
    case "confirm-save": {
      const name = $("#saved-name").value.trim();
      if (!name) {
        $("#saved-name").focus();
        return;
      }
      const q = value;
      save("saved", [
        { name, query: q, scope: scope() },
        ...app.saved.filter((x) => x.query !== q || x.scope !== scope()),
      ]);
      dialog.close();
      controls();
      toast("Query saved");
      break;
    }
    case "delete-saved": {
      const [tenant, query] = JSON.parse(value);
      if (tenant !== scope()) return;
      const saved = app.saved;
      const entry = saved.find((x) => x.scope === tenant && x.query === query);
      if (entry) {
        save(
          "saved",
          saved.filter((x) => x !== entry),
        );
        toast("Removed " + entry.name);
      }
      return routePage();
    }
    case "dismiss":
      dialog.close();
      break;
    case "format-query":
      editor.format();
      break;
    case "toggle-logs":
      if (!logView()) return;
      app.logsHidden = !app.logsHidden;
      if (app.logsHidden) {
        closeDetails();
        $("#drawer").replaceChildren();
        app.exporting?.abort();
      }
      updateUrl();
      return run({ record: false, keepTime: true, keepQuery: true });
    case "view":
      return setView(value);
    case "overview-logs":
      app.logsHidden = false;
      app.view = "logs";
      app.filters = [];
      setQuery(value);
      return run({ keepTime: true });
    case "copy-overview":
      if (app.lastRun && app.overview) return copy(JSON.stringify(app.overview, null, 2));
      break;
    case "save-overview": {
      if (!app.lastRun || !app.overview) return;
      const { query, ...bounds } = app.lastRun;
      download(
        new Blob([JSON.stringify({ ...app.overview, bounds }, null, 2)], { type: "application/json" }),
        "open-vlogs-overview.json",
      );
      break;
    }
    case "sidebar":
      if (value !== "labels") clearLabels();
      if (value !== "streams") {
        app.streamQuery?.controller.abort();
        app.streamQuery = null;
      }
      app.sidebar = value;
      $("#find-field").value = "";
      return renderFields();
    case "filters":
      document.body.classList.add("mobile-filters");
      $("#scrim").hidden = false;
      break;
    case "toggle-filter": {
      if (innerWidth <= 900) {
        document.body.classList.remove("mobile-filters");
        $("#scrim").hidden = true;
      } else $("#explorer").classList.toggle("filters-hidden");
      break;
    }
    case "toggle-field": {
      if (app.expanded.has(value)) app.expanded.delete(value);
      else app.expanded.add(value);
      renderFields();
      if (!app.expanded.has(value) || app.values.has(value)) break;
    }
    case "load-field": {
      const req = app.live ? app.tail : app.request;
      const d = await data(
        "field_values",
        { query: fullQuery(), ...app.bounds, field: value, ignore_pipes: 1, limit: 25 },
        req?.signal,
      );
      if (!req?.signal.aborted && req === (app.live ? app.tail : app.request)) {
        app.values.set(value, d.values || []);
        renderFields();
      }
      break;
    }
    case "more-field":
      if (app.shown.has(value)) app.shown.delete(value);
      else app.shown.add(value);
      renderFields();
      break;
    case "include":
    case "exclude": {
      addFilter(fieldFilter(JSON.parse(value), op === "exclude"));
      break;
    }
    case "stream":
      addFilter(fieldFilter(JSON.parse(value)));
      break;
    case "unfilter":
      app.filters.splice(+value, 1);
      return run();
    case "clear-filters":
      app.filters = [];
      return run();
    case "group":
    case "row-group":
      return groupPicker(b, fieldList);
    case "set-row-group":
      app.by = value;
      rememberField(value);
      saveView("group");
      updateUrl();
      renderRows(true);
      break;
    case "set-group":
      app.group = value;
      rememberField(value);
      app.hiddenSeries.clear();
      return run({ record: false, keepTime: true });
    case "top":
      return topPanel();
    case "apply-top":
      if (chooseTop()) return run({ record: false, keepTime: true, page: app.page });
      break;
    case "hit-focus":
      return zoom(...JSON.parse(value));
    case "hit-stop":
      app.loadHits?.abort();
      break;
    case "retry-volume": {
      if (!app.lastRun || app.request.signal.aborted)
        return run({ keepTime: true, record: false, page: app.page });
      resetProgress();
      drawChart();
      const signal = app.request.signal;
      await chartRequest(app.lastRun, signal);
      if (!signal.aborted) pagination();
      break;
    }
    case "interval":
      return menu(
        b,
        item("set-step", "Automatic", 0, !app.step) +
          steps.map((n) => item("set-step", stepLabel(n), n, app.step === n)).join(""),
        { width: 165 },
      );
    case "set-step":
      app.step = +value;
      return run({ record: false, keepTime: true });
    case "chart-menu":
      return menu(
        b,
        item("chart-type", "Bars", "bars", app.chartType === "bars", "chart-column") +
          item("chart-type", "Lines", "line", app.chartType === "line", "chart-line") +
          "<hr>" +
          (app.group ? item("top", "Top " + app.top + " values…", "", "", "list-filter") : "") +
          (app.group && app.chartType === "bars"
            ? item("stacked", "Stacked bars", "", app.stacked)
            : "") +
          item("cumulative", "Cumulative hits", "", app.cumulative) +
          (chartOnly()
            ? ""
            : item(
                "collapse-chart",
                app.chartHidden ? "Expand chart" : "Collapse chart",
                "",
                "",
                app.chartHidden ? "chevron-down" : "chevron-up",
              )),
      );
    case "collapse-chart":
    case "chart-type":
    case "cumulative":
    case "stacked":
      if (op === "collapse-chart") {
        app.chartHidden = !app.chartHidden;
        $("#chart").hidden = app.chartHidden;
        $("#legend").parentElement.hidden = app.chartHidden;
      } else if (op === "chart-type") app.chartType = value;
      else if (op === "cumulative") app.cumulative = !app.cumulative;
      else app.stacked = !app.stacked;
      saveView("chart");
      updateUrl();
      drawChart();
      break;
    case "series-copy":
      return copy(app.series[+value].name);
    case "series-include":
    case "series-exclude": {
      const s = app.series[+value];
      if (s && !s.overflow && app.group)
        addFilter(fieldFilter([app.group, s.fields[app.group]], op === "series-exclude"));
      break;
    }
    case "toggle-series": {
      const s = app.series[+value];
      if (e.shiftKey && app.group && Object.hasOwn(s.fields, app.group)) {
        addFilter(fieldFilter([app.group, s.fields[app.group]]));
        break;
      }
      if (app.hiddenSeries.has(s.id)) app.hiddenSeries.delete(s.id);
      else app.hiddenSeries.add(s.id);
      drawChart();
      break;
    }
    case "columns":
      return columnsPanel(fieldList(), defaultColumns());
    case "select-columns":
      for (const el of $$(".column-choice:not([hidden]) input")) el.checked = value === "1";
      break;
    case "column-up":
    case "column-down":
      return moveColumn(b, op === "column-up" ? -1 : 1);
    case "reset-columns":
    case "apply-columns":
      if (applyColumns(op === "reset-columns")) {
        updateUrl();
        renderRows();
      }
      break;
    case "wrap":
      app.wrap = !app.wrap;
      save("wrap", app.wrap);
      updateUrl();
      renderRows();
      break;
    case "link":
      return copy(queryLink());
    case "export":
      return exportMenu(b);
    case "export-options":
      return exportOptions();
    case "download":
      return exportRows(value);
    case "page-download":
      return exportRows(value, "selected");
    case "confirm-export":
      return exportRows(
        $("#export-type").value,
        $("#export-rows").value,
        $("#export-name").value,
        $("#export-disk")?.checked,
      );
    case "copy-results":
      return copyResults();
    case "page-size":
      return menu(
        b,
        [50, 100, 250, 500, 1000]
          .map((n) => item("set-size", n + " per page", n, n === app.limit))
          .join("") +
          "<hr>" +
          item("custom-size", "Custom size…"),
        { width: 160 },
      );
    case "custom-size":
      return sizePanel();
    case "set-size":
    case "apply-size":
    case "confirm-size":
      if (!setSize(op === "apply-size" ? $("#custom-size").value : value, op === "confirm-size")) break;
      return run({ record: false, keepTime: true });
    case "prev":
    case "next":
      return run({
        page: Math.max(0, app.page + (op === "next" ? 1 : -1)),
        record: false,
        keepTime: true,
      });
    case "sort": {
      if (value === "_time" && !splitQuery(app.query).pipes.length) {
        app.ascending = !app.ascending;
        return run({ record: false, keepTime: true });
      }
      const field = quoteField(value),
        up = " | sort by (" + field + ")",
        down = " | sort by (" + field + " desc)";
      setQuery(
        app.query.endsWith(down)
          ? app.query.slice(0, -down.length) + up
          : app.query.endsWith(up)
            ? app.query.slice(0, -up.length) + down
            : addStage(app.query, down.slice(3)),
      );
      return run({ keepTime: true });
    }
    case "expand":
      app.expandedRows ??= new Set();
      if (app.expandedRows.has(+value)) app.expandedRows.delete(+value);
      else app.expandedRows.add(+value);
      renderRows();
      break;
    case "detail":
      return detail(+value);
    case "detail-prev":
      return detail(app.selected - 1);
    case "detail-next":
      return detail(app.selected + 1);
    case "detail-tab":
      return detail(app.selected, value);
    case "detail-close":
      closeDetails();
      app.livePaused = false;
      break;
    case "copy-event":
      return copy(JSON.stringify(app.rows[app.selected], null, 2));
    case "copy-msg":
      return copy(app.rows[app.selected]._msg);
    case "copy-value":
      return copy(value);
    case "sources":
      location.hash = "sources";
      break;
    case "explore":
      location.hash = "explore";
      break;
    case "source":
      return sourcePanel(+value);
    case "copy-command":
      return copy($("#source-command").textContent);
    case "preview-source":
    case "send-source":
      return sendSource(+value, op === "preview-source");
    case "view-ingested":
    case "reset":
      dialog.close();
      resetTime();
      app.ascending = false;
      app.group = app.sample ? "level" : "";
      await refreshWorkspace();
      return applyExample("*");
    case "refresh-rules":
    case "reload-rules":
    case "build-rule":
    case "export-rule":
    case "preview-rule":
      return rulesAction(op, b, routePage);
    case "probe": {
      b.disabled = true;
      try {
        const r = await fetch(endpoint("api/cluster/probe"), { method: "POST" });
        if (!r.ok) throw Error("Could not probe storage nodes");
        const data = await r.json();
        toast(data.ok ? "All storage nodes responded" : "Some nodes did not respond");
        return routePage();
      } finally {
        b.disabled = false;
      }
    }
    case "refresh-status":
      await refreshWorkspace();
      return renderPage();
    case "flush":
    case "snapshot":
    case "snapshots": {
      const resource = {
        flush: "force_flush",
        snapshot: "partition/snapshot/create",
        snapshots: "partition/snapshot/list",
      }[op];
      const response = await fetch(endpoint("internal/" + resource), { method: "POST" });
      if (!response.ok) throw Error(await response.text());
      if (op === "flush") {
        toast("Flushed pending events");
        return routePage();
      }
      const paths = await response.json();
      modal(
        op === "snapshot" ? "Snapshot created" : "Snapshots",
        paths.length
          ? paths.map((x) => `<pre>${esc(x)}</pre>`).join("")
          : "<p>No partitions to snapshot.</p>",
      );
      break;
    }
  }
}
function handleError(e) {
  if (e.name !== "AbortError") {
    console.error(e);
    toast(e.message);
  }
}
document.addEventListener("click", (e) => {
  if (e.target.closest("a[href]")?.closest("#rows,#drawer")) return;
  if (e.target.closest("#pick-group")) return;
  const b = e.target.closest("[data-action]");
  const wasMenu = popup.contains(e.target);
  if (wasMenu || popup.anchor !== b) closeMenu();
  if (e.target === $("#scrim")) {
    closeDetails();
    app.livePaused = false;
    document.body.classList.remove("mobile-filters");
    return;
  }
  if (b && !b.disabled && !b.closest("[inert]"))
    execAction(b.dataset.action, b.dataset.value || "", b, e).catch(handleError);
});
dialog.addEventListener("close", () => {
  const t = $("#toast");
  if (t && dialog.contains(t)) document.body.append(t);
});
dialog.addEventListener("click", (e) => {
  if (e.target === dialog && e.target.getBoundingClientRect) {
    const b = dialog.getBoundingClientRect();
    if (e.clientX < b.left || e.clientX > b.right || e.clientY < b.top || e.clientY > b.bottom)
      dialog.close();
  }
});
document.addEventListener("keydown", (e) => {
  if (e.isComposing || e.keyCode === 229) return;
  const command = e.metaKey || e.ctrlKey;
  if (dialog.open) {
    if (e.key === "Enter" && e.target.tagName === "INPUT" && e.target.type !== "checkbox") {
      e.preventDefault();
      $(".modal-foot .primary", dialog)?.click();
    }
    return;
  }
  if (e.key === "Escape") {
    closeMenu();
    editor.dismiss();
    document.body.classList.remove("mobile-filters");
    if (!$("#drawer").hidden) {
      closeDetails();
      app.livePaused = false;
    } else $("#scrim").hidden = true;
    if (e.target === query) query.blur();
    return;
  }
  if (!$("#drawer").hidden) {
    if (e.target.tagName !== "INPUT" && ["ArrowUp", "ArrowDown"].includes(e.key)) {
      e.preventDefault();
      detail(app.selected + (e.key === "ArrowDown" ? 1 : -1));
    }
    if (e.key === "Tab") {
      const focus = $$("button:not(:disabled),input", $("#drawer"));
      if (
        (e.shiftKey && document.activeElement === focus[0]) ||
        (!e.shiftKey && document.activeElement === focus.at(-1))
      ) {
        e.preventDefault();
        (e.shiftKey ? focus.at(-1) : focus[0]).focus();
      }
    }
    return;
  }
  if ($("#explorer").hidden) return;
  if (command && e.key === "Enter") {
    e.preventDefault();
    run();
    return;
  }
  if (command && e.key.toLowerCase() === "s") {
    e.preventDefault();
    if (app.verifyingTenant) return toast("Waiting for the server to confirm the tenant.");
    savePanel(query.value);
    return;
  }
  if (e.target === query) {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      run();
    }
    return;
  }
  if (e.target.tagName === "INPUT" || e.target.tagName === "TEXTAREA" || command || e.altKey) return;
  if (e.key === "?") showHelp();
  if (e.key === "q") {
    e.preventDefault();
    query.focus();
    query.select();
  }
  if (e.key === "/") {
    e.preventDefault();
    if (innerWidth <= 900) $("[data-action=filters]").click();
    else $("#explorer").classList.remove("filters-hidden");
    $("#find-field").focus();
  }
  if ((e.key === "Enter" || e.key === " ") && e.target.matches(".log-row,.json-list pre")) {
    e.preventDefault();
    e.target.click();
  }
});
function seriesMenu(e) {
  const anchor = e.target.closest("[data-action=toggle-series]");
  if (!anchor) return;
  e.preventDefault();
  const index = anchor.dataset.value;
  const s = app.series[+index];
  menu(
    anchor,
    item("series-copy", "Copy label", index, false, "copy") +
      (!app.group || s.overflow
        ? ""
        : item("series-include", "Include this value", index, false, "plus") +
          item("series-exclude", "Exclude this value", index, false, "minus")),
    { left: true },
  );
}
$("#legend").addEventListener("contextmenu", seriesMenu);
$("#legend").addEventListener("keydown", (e) => {
  if (e.altKey && e.key === "Enter") seriesMenu(e);
});
$("#find-field").addEventListener("input", renderFields);
window.addEventListener("resize", () => {
  closeMenu();
});
// A native hash change can replace the current entry with a different
// canonical search string but the same #explore hash. Back/Forward then
// fires popstate alone. Restore the complete OV link, including its scope.
window.addEventListener("popstate", () => {
  if (location.search !== activeSearch) location.reload();
});
function runBookmark(settings) {
  Object.assign(app, settings);
  linkedView = new URLSearchParams({
    columns: JSON.stringify(app.visible),
    by: app.by,
    display: JSON.stringify(app.display),
    cumulative: app.cumulative ? "1" : "0",
  });
  app.linkedSize = true;
  setQuery(app.query);
  return run({ record: false });
}
async function navigate() {
  if (!(await routePage())) return;
  const hash = location.hash;
  const bookmark = vmuiBookmark(hash);
  if (!bookmark) return run({ record: false });
  dialog.close();
  autoRefresh(0);
  resetProgress();
  app.busy = false;
  settingsFromScope();
  resetTime();
  setQuery("*");
  controls();
  if (bookmark.error) return notice(bookmark.error);
  if (!app.workspace) return notice("Cannot verify the workspace. No VMUI query was run.");
  const { tenant, settings } = bookmark;
  if (tenant && tenant !== scope()) {
    notice("This VMUI link requests tenant " + tenant + ". No query was run.");
    if (app.pinnedTenant || app.sample) return;
    const prompt = modal(
      "Open VMUI bookmark?",
      `<p>This link requests tenant ${esc(tenant)}. You are viewing ${esc(scope())}. Your saved tenant will stay the same.</p><pre>${esc(settings.query)}</pre>`,
      action("dismiss", "Cancel") +
        action("open-bookmark", "Run in " + tenant, "play", "", "btn primary"),
    );
    $("[data-action=open-bookmark]", prompt).onclick = () => {
      if (location.hash !== hash || !prompt.open || app.pinnedTenant || app.sample) return;
      prompt.close();
      temporaryTenant = true;
      app.selectedTenant = tenant;
      settingsFromScope();
      runBookmark(settings).catch(handleError);
    };
    return;
  }
  return runBookmark(settings);
}
window.addEventListener("hashchange", async () => {
  if (location.search !== activeSearch) return;
  if (app.pinnedTenant && !app.sample) replaceLink(location.href);
  if ($("[data-action=open-bookmark]", dialog)) dialog.close();
  if (app.exporting) {
    app.exporting.abort();
    dialog.close();
  }
  closeMenu();
  closeDetails();
  cancelRead();
  controls();
  await navigate();
});
async function init() {
  $$("i[data-icon]").forEach((i) => (i.outerHTML = icon(i.dataset.icon)));
  await refreshWorkspace(true);
  loadView(linkedView);
  setIcon();
  setQuery(app.query);
  controls();
  bindTable(updateUrl);
  bindChart(zoom);
  bindStats(zoom);
  await navigate();
}
init().catch(handleError);
