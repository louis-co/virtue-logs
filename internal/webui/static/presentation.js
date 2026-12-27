import {
  $,
  $$,
  app,
  scope,
  read,
  save,
  action,
  item,
  icon,
  tiny,
  esc,
  menu,
  modal,
  toast,
} from "./ui.js";

function fields(input) {
  return Array.isArray(input)
    ? [...new Set(input.filter((x) => typeof x === "string" && x.length > 0))]
    : [];
}
function json(s, fallback) {
  try {
    return JSON.parse(s);
  } catch {
    return fallback;
  }
}
const orders = {
  most: "Most events",
  fewest: "Fewest events",
  asc: "A to Z",
  desc: "Z to A",
  first: "First on page",
};
function widths(raw) {
  const result = Object.create(null);
  for (const [k, v] of Object.entries(raw || {}))
    if (Number.isFinite(v) && v >= 60 && v <= 1200) result[k] = v;
  return result;
}
const storageKey = (kind) => kind + "." + scope();
export function loadView(link = new URLSearchParams()) {
  const option = (name, fallback) => (link.has(name) ? link.get(name) : fallback);
  const saved = read(storageKey("groups"), {});
  const groupBy = option("by", saved.by);
  app.by = typeof groupBy === "string" ? groupBy : app.group || "_stream";
  app.groupOrder = option("order", saved.order);
  if (!Object.hasOwn(orders, app.groupOrder)) app.groupOrder = "most";
  app.display = fields(json(option("display", ""), saved.display));
  if (!app.display.length) app.display = ["_msg"];
  app.visible = fields(json(option("columns", ""), read(storageKey("columns"), [])));
  app.columnWidths = widths(json(option("widths", ""), read(storageKey("widths"), {})));
  app.recent = fields(read(storageKey("recent-fields"), [])).slice(0, 10);
  app.chartHidden = read("chart-hidden", false) === true;
  app.chartType = option("chart", read(storageKey("chart-type"), "bars")) === "line" ? "line" : "bars";
  app.cumulative = option("cumulative", read(storageKey("cumulative"), false) ? "1" : "0") === "1";
  app.stacked = option("stacked", read(storageKey("stacked"), true) ? "1" : "0") !== "0";
  const n = Number(option("top", read(storageKey("top"), 8)));
  app.top = Number.isInteger(n) && n >= 1 && n <= 100 ? n : 8;
  app.wrap = option("wrap", app.wrap ? "1" : "0") === "1";
}
export function saveView(kind) {
  if (kind === "group") {
    save(storageKey("groups"), { by: app.by, display: app.display, order: app.groupOrder });
  } else if (kind === "columns") {
    save(storageKey("columns"), app.visible);
    save(storageKey("widths"), app.columnWidths);
  } else {
    save(storageKey("chart-type"), app.chartType);
    save(storageKey("stacked"), app.stacked);
    save(storageKey("cumulative"), app.cumulative);
    save(storageKey("top"), app.top);
    save("chart-hidden", app.chartHidden);
  }
}
export function rememberField(field) {
  if (!field) return;
  app.recent = [...new Set([field, ...app.recent])].slice(0, 10);
  save(storageKey("recent-fields"), app.recent);
}
export function groupPicker(button, names) {
  const rows = button.dataset.action === "row-group";
  const group = rows ? app.by : app.group;
  const op = rows ? "set-row-group" : "set-group";
  const html = `<div class="filter-search">${icon("search", 14)}<input id="pick-group" aria-label="Find a group field" placeholder="Find a field…" autocomplete="off"></div><div id="group-choices"></div>`;
  menu(button, html, { width: 278 });
  const node = $("#pick-group");
  if (!node) return;
  node.dataset.op = op;
  node.oninput = () => refreshPicker(names());
  node.focus({ preventScroll: true });
  node.oninput();
}
export function refreshPicker(names) {
  const input = $("#pick-group");
  if (!input) return;
  const op = input.dataset.op;
  const active = op === "set-group" ? app.group : app.by;
  const match = (s) => s.toLowerCase().includes(input.value.toLowerCase());
  const recent = app.recent.filter(match);
  const rest = [...new Set([active, ...names])].filter((k) => k && match(k) && !recent.includes(k));
  const choice = (k) => item(op, k, k, k === active);
  $("#group-choices").innerHTML =
    (!input.value ? item(op, "None", "", !active) : "") +
    (recent.length ? "<p>Recent fields</p>" + recent.map(choice).join("") : "") +
    (rest.length ? "<p>All fields</p>" + rest.map(choice).join("") : "") +
    (!recent.length && !rest.length ? '<div class="compact-empty">No matching fields</div>' : "");
}
export function topPanel() {
  modal(
    "Chart series",
    `<label>Top values to show<input id="series-limit" type="number" min="1" max="100" step="1" value="${app.top}"></label><p class="small">Choose 1 to 100. Remaining events appear together under Other.</p>`,
    action("dismiss", "Cancel") + action("apply-top", "Apply", "check", "", "btn primary"),
  );
}
export function chooseTop() {
  const n = Number($("#series-limit").value);
  if (!Number.isInteger(n) || n < 1 || n > 100) {
    toast("Choose a whole number from 1 to 100");
    return false;
  }
  app.top = n;
  saveView("chart");
  $("#dialog").close();
  return true;
}
export function columnsPanel(names, defaults) {
  const grouped = app.view === "groups";
  const active = grouped ? app.display : app.visible.length ? app.visible : defaults;
  const all = fields([...active, ...names]);
  const choices = all
    .map(
      (k) => `<div class="column-choice">
    <label><input type="checkbox" value="${esc(k)}" ${active.includes(k) ? "checked" : ""}><span class="truncate mono" title="${esc(k)}">${esc(k)}</span></label>
    ${tiny("column-up", "Move " + k + " up", "arrow-up")}${tiny("column-down", "Move " + k + " down", "arrow-down")}</div>`,
    )
    .join("");
  const order = `<label>Group order<select id="group-order">${Object.entries(orders)
    .map(([k, v]) => `<option value="${k}" ${k === app.groupOrder ? "selected" : ""}>${v}</option>`)
    .join("")}</select></label>`;
  const dialog = modal(
    grouped ? "Group display" : "Table columns",
    (grouped ? order : "") +
      `<p class="small">Select and order the fields to show. ${grouped ? "Messages appear without a prefix." : "You can also drag and resize columns in the table."}</p>
    <div class="column-tools"><input id="find-column" type="search" placeholder="Find a field…" aria-label="Find a column">${action("select-columns", "Select all", "", "1", "text-btn")}${action("select-columns", "Clear", "", "0", "text-btn")}</div>
    <div class="column-list">${choices}</div>`,
    action("reset-columns", "Use defaults") +
      action("apply-columns", "Apply", "check", "", "btn primary"),
    "column-panel",
  );
  $("#find-column", dialog).oninput = (e) => {
    const text = e.target.value.toLowerCase();
    for (const el of $$(".column-choice", dialog))
      el.hidden = !$("input", el).value.toLowerCase().includes(text);
  };
}
export function moveColumn(button, direction) {
  const el = button.closest(".column-choice");
  const choices = $$(".column-choice:not([hidden])");
  const next = choices[choices.indexOf(el) + direction];
  if (!next) return;
  if (direction < 0) next.before(el);
  else next.after(el);
  button.focus();
}
export function applyColumns(reset) {
  const grouped = app.view === "groups";
  const chosen = $$(".column-list input:checked").map((el) => el.value);
  if (!reset && !chosen.length) {
    toast("Choose at least one field or use defaults");
    return false;
  }
  if (grouped) {
    app.display = reset ? ["_msg"] : chosen;
    app.groupOrder = reset ? "most" : $("#group-order").value;
    saveView("group");
  } else {
    app.visible = reset ? [] : chosen;
    if (reset) app.columnWidths = Object.create(null);
    saveView("columns");
  }
  $("#dialog").close();
  return true;
}
