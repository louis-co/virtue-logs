import { $, app, read, save, modal, action, icon, esc, count, toast, root } from "./ui.js";

const tints = {
  Indigo: "#4f46e5",
  Ocean: "#0369a1",
  Forest: "#047857",
  Amber: "#b45309",
  Red: "#be123c",
  Slate: "#334155",
};
const instanceKey = "icon." + root.pathname;
function tint() {
  const choice = read(instanceKey, "Indigo");
  return Object.hasOwn(tints, choice) ? choice : "Indigo";
}
export function setIcon() {
  const color = tints[tint()];
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 36 36"><rect width="36" height="36" rx="10" fill="${color}"/><path fill="white" d="M7 10h11l4 4H11zM7 16h11l3 4H11zM7 22h9l3 4h-8zM25 10h5L20 26h-5z"/></svg>`;
  // Keep the bundled default icon for offline and restricted deployments.
  const link = $("link[rel=icon]");
  const src = tint() === "Indigo" ? "mark.svg" : "data:image/svg+xml," + encodeURIComponent(svg);
  if (link.getAttribute("href") !== src) link.setAttribute("href", src);
  $(".brand img").setAttribute("src", src);
}
const check = (name, label, value) =>
  `<label class="check-row"><input type="checkbox" id="pref-${name}" ${value ? "checked" : ""}>${esc(label)}</label>`;
export function settingsPanel() {
  modal(
    "Explorer settings",
    `<div class="settings-items">
  <div class="settings-section"><h3>Log display</h3>
  ${check("wrap", "Wrap long lines", app.wrap)}
  ${check("dense", "Compact table rows", app.dense)}
  ${check("ansi", "Show ANSI colors and emphasis", app.ansi)}
  ${check("links", "Open explicit Markdown web links in a new tab", app.links)}
  </div><div class="settings-section"><h3>Queries</h3>
  ${check("warn", "Confirm before loading more than 1,000 rows", read("warn-large", true))}
  <p class="small">Applies to the page size in all tabs on this site.</p></div>
  <div class="settings-section"><h3>Installation color</h3>
  <div class="tint-options">${Object.entries(tints)
    .map(
      ([name, color]) =>
        `<label title="${name}" style="--tint-color:${color}"><input type="radio" name="icon-choice" value="${name}" aria-label="${name}" ${tint() === name ? "checked" : ""}><span>${icon("check", 16)}</span></label>`,
    )
    .join("")}</div>
  <p class="small">Distinguish this installation in your browser tabs. Preferences stay in this browser.</p></div></div>`,
    action("dismiss", "Cancel") + action("save-settings", "Apply", "check", "", "btn primary"),
  );
}
export function saveSettings() {
  for (const k of ["wrap", "dense", "ansi", "links"]) {
    app[k] = $("#pref-" + k).checked;
    save(k, app[k]);
  }
  save("warn-large", $("#pref-warn").checked);
  save(instanceKey, $("[name=icon-choice]:checked").value);
  setIcon();
  $("#dialog").close();
}
export function sizePanel() {
  modal(
    "Rows per page",
    `<label>Page size<input type="number" inputmode="numeric" id="custom-size" value="${app.limit}" min="1" max="10000" step="1"></label><p class="small">Choose 1 to 10,000. A larger page uses more browser memory.</p>`,
    action("dismiss", "Cancel") + action("apply-size", "Apply", "check", "", "btn primary"),
  );
  $("#custom-size").select();
}
export function setSize(value, confirmed = false) {
  const n = Number(value);
  if (!Number.isInteger(n) || n < 1 || n > 10000) {
    toast("Use a whole number from 1 to 10,000");
    return false;
  }
  if (n > 1000 && !confirmed && read("warn-large", true)) {
    modal(
      "Load " + count(n) + " rows?",
      `<p>This many events can slow the browser, particularly when messages are large.</p>${check("skip", "Skip this warning in all tabs", false)}<p class="small">You can turn this warning back on in Explorer settings.</p>`,
      action("dismiss", "Cancel") + action("confirm-size", "Load rows", "list", n, "btn primary"),
    );
    return false;
  }
  if (confirmed && $("#pref-skip").checked) save("warn-large", false);
  $("#dialog").close();
  app.limit = n;
  save("limit", n);
  return true;
}
