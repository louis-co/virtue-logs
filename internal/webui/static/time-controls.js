import {
  $,
  app,
  esc,
  data,
  queryTime,
  modal,
  action,
  save,
  toast,
  displayedRange,
  ranges,
  icon,
  fmtTime,
} from "./ui.js";
import { effectiveZone, validZone, offsetLabel, wallTime, instants } from "./timezone.js";
import { splitQuery } from "./syntax.js";

function hasTime(q) {
  return (
    q.includes("_time") &&
    splitQuery(q).tokens.some((t) => t.text === "_time" || /^["'`]_time["'`]$/.test(t.text))
  );
}
export async function resolveBounds(query, signal) {
  const fallback = queryTime();
  app.rangeFromQuery = false;
  if (app.manualTimeFor !== app.query) {
    app.manualTimeFor = null;
    app.timeAnchor = null;
  }
  if (app.manualTimeFor === app.query) {
    if (app.timeAnchor) fallback.time = app.timeAnchor;
    return fallback;
  }
  if (!app.followTime || !hasTime(query)) return fallback;
  const range = await data("query_time_range", { query, include_bounds: 1 }, signal);
  if (signal.aborted || !range.hasTimeFilter || !range.evaluationTime) return fallback;
  const bounds = { time: range.evaluationTime };
  if (range.hasStart) bounds.start = range.start;
  if (range.hasEnd && range.endExclusive) bounds.end = range.endExclusive;
  else if (!range.hasEnd && Date.parse(range.start) < Date.parse(range.evaluationTime))
    bounds.end = range.evaluationTime;
  if (!range.hasStart && app.duration && bounds.end) {
    const from = Date.parse(bounds.end) - app.duration * 1000;
    if (from >= -9223372036854) bounds.start = new Date(from).toISOString();
  }
  app.rangeFromQuery = true;
  return bounds;
}
export function timeHeading() {
  const range = displayedRange();
  const date = (t) => fmtTime(t, "md") + " " + fmtTime(t, "hm");
  const time = range
    ? date(range[0]) + " – " + date(range[1])
    : app.rangeFromQuery
      ? "From query"
      : ranges[app.duration];
  const zone = effectiveZone(app.zone);
  const offset = $("#zone-button");
  const end = range?.[1] - 1;
  const a = offsetLabel(range?.[0] ?? Date.now(), app.zone);
  const b = offsetLabel(range ? end : Date.now(), app.zone);
  offset.textContent = a === b ? a : a + " → " + b;
  offset.title = zone + " · Change time zone";
  offset.setAttribute("aria-label", "Change time zone · " + zone + " · " + offset.textContent);
  const title = $("#time-button");
  title.classList.toggle("from-query", !!app.rangeFromQuery);
  title.innerHTML =
    icon(app.rangeFromQuery ? "braces" : "clock-3", 15) +
    "<span>" +
    esc(time) +
    "</span>" +
    icon("chevron-down", 13);
  title.title =
    (app.rangeFromQuery ? "LogsQL · " : "") +
    (app.bounds?.start || "Open start") +
    " – " +
    (app.bounds?.end || "Open end") +
    " · " +
    zone;
}
export function zonePanel() {
  const zones = Array.from(
    new Set([
      "local",
      "UTC",
      effectiveZone("local"),
      app.zone,
      ...(Intl.supportedValuesOf?.("timeZone") || []),
    ]),
  );
  modal(
    "Time zone & query range",
    `<label>Display time zone<input id="zone-name" list="zone-options" value="${esc(app.zone)}" autocomplete="off" spellcheck="false" maxlength="96"><datalist id="zone-options">${zones.map((k) => `<option value="${esc(k)}"></option>`).join("")}</datalist></label>
  <div class="inline">${action("choose-zone", "Local · " + effectiveZone("local"), "", "local")}${action("choose-zone", "UTC", "", "UTC")}</div>
  <p id="zone-preview" class="small"></p>
  <label class="check-row"><input type="checkbox" id="follow-time" ${app.followTime ? "checked" : ""}>Follow the LogsQL _time filter</label>
  <p class="small">Follow a query’s time window when you run it. Zooming or choosing a range narrows the view until you edit the query. Changing the display zone leaves stored timestamps unchanged.</p>`,
    action("dismiss", "Cancel") + action("apply-zone", "Apply", "check", "", "btn primary"),
  );
  const input = $("#zone-name");
  input.select();
  input.oninput = () => {
    const zone = input.value.trim();
    const stamp = displayedRange()?.[0] ?? Date.now();
    $("#zone-preview").textContent = validZone(zone)
      ? wallTime(stamp, zone).replace("T", " ") + " · " + offsetLabel(stamp, zone)
      : "Enter local, UTC or a time zone such as Europe/Zurich.";
  };
  input.oninput();
}
export function setZone(zone, followTime) {
  if (!validZone(zone)) {
    toast("Choose a valid IANA time zone, local or UTC");
    return false;
  }
  app.zone = zone;
  save("zone", zone);
  if (followTime !== app.followTime) {
    app.followTime = followTime;
    save("followTime", followTime);
    app.timeAnchor = null;
    app.manualTimeFor = null;
    app.timeHistory = [];
  }
  $("#dialog").close();
  return true;
}

export function customTime() {
  const current = displayedRange();
  const end = current?.[1] ?? Date.now();
  const start = current?.[0] ?? end - (app.duration || 3600) * 1000;
  const field = (
    key,
    label,
    stamp,
  ) => `<div><label>${label}<input type="datetime-local" id="custom-${key}" step="0.001" value="${wallTime(stamp, app.zone)}"></label>
   <label class="time-duplicate" hidden>Which occurrence?<select id="${key}-choice"></select></label><p class="small" id="${key}-hint"></p></div>`;
  modal(
    "Custom time range",
    `<p class="muted">${esc(effectiveZone(app.zone))} · End is exclusive.</p>${field("start", "From", start)}${field("end", "To", end)}`,
    action("dismiss", "Cancel") + action("apply-time", "Apply time range", "check", "", "btn primary"),
  );
  for (const [key, stamp] of [
    ["start", start],
    ["end", end],
  ]) {
    const input = $("#custom-" + key),
      select = $("#" + key + "-choice"),
      hint = $("#" + key + "-hint");
    input.oninput = () => {
      const choices = instants(input.value, app.zone);
      select.parentElement.hidden = choices.length < 2;
      select.innerHTML = choices
        .map(
          (ms, i) =>
            `<option value="${ms}" ${ms === stamp ? "selected" : ""}>${i ? "Later" : "Earlier"} · ${offsetLabel(ms, app.zone)} · ${new Date(ms).toISOString()}</option>`,
        )
        .join("");
      hint.textContent = choices.length
        ? choices.length === 1
          ? offsetLabel(choices[0], app.zone) + " · " + new Date(choices[0]).toISOString()
          : ""
        : "This local time does not exist in the selected zone.";
      hint.classList.toggle("time-error", !choices.length);
    };
    input.oninput();
  }
}
export function readCustomTime() {
  const stamps = ["start", "end"].map((k) => {
    const t = instants($("#custom-" + k).value, app.zone);
    return t.length === 1 ? t[0] : t.find((n) => n === Number($("#" + k + "-choice").value));
  });
  if (stamps.some((x) => !Number.isFinite(x) || Math.abs(x) > 9223372036854)) {
    toast("Choose valid times in this zone between 1677 and 2262");
    return;
  }
  if (stamps[1] <= stamps[0]) {
    toast("Choose an end after the start");
    return;
  }
  $("#dialog").close();
  return stamps;
}
export function manualRange() {
  app.timeAnchor = app.bounds?.time || null;
  app.manualTimeFor = hasTime(app.query) || app.rangeFromQuery ? app.query : null;
  app.rangeFromQuery = false;
}
