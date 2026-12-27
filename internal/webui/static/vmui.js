// VictoriaLogs v1.57 VMUI uses a hash router. Interpret only data for the
// explorer. Never merge fragment parameters into the URL or a request.
import { quoteField } from "./syntax.js";

const presets = {
  last_5_minutes: 300,
  last_15_minutes: 900,
  last_30_minutes: 1800,
  last_1_hour: 3600,
  last_3_hours: 10800,
  last_6_hours: 21600,
  last_12_hours: 43200,
  last_24_hours: 86400,
  last_2_days: 172800,
  last_7_days: 604800,
  last_30_days: 2592000,
  last_90_days: 7776000,
  last_180_days: 15552000,
  last_1_year: 31536000,
};
const units = { y: 31536000000, w: 604800000, d: 86400000, h: 3600000, m: 60000, s: 1000, ms: 1 };
function milliseconds(input) {
  if (!input || input.length > 80) return NaN;
  const part = /(\d+(?:\.\d+)?)(ms|[ywdhms])/gy;
  let total = 0;
  while (part.lastIndex < input.length) {
    const match = part.exec(input);
    if (!match) return NaN;
    total += Number(match[1]) * units[match[2]];
  }
  return total;
}

function timeRange(params) {
  const relative = params.get("g0.relative_time");
  // Even a rolling bookmark contains the last execution's end_input.
  if (Object.hasOwn(presets, relative)) return { duration: presets[relative] };
  if (relative === "today" || relative === "yesterday") {
    const day = new Date();
    day.setHours(relative === "today" ? 24 : 0, 0, 0, -1);
    return { start: +day - 86400000, end: +day };
  }
  if (relative && relative !== "none") return;
  const raw = params.get("g0.end_input");
  if (raw === null && !relative) return { duration: 300 };
  // Custom ranges are emitted as UTC instants and compound durations,
  // e.g. 1h12s333ms. Keep the explorer's millisecond precision.
  const match = /^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z$/.exec(raw);
  if (!match) return;
  const stamp = Date.parse(match[1] + "Z");
  if (!Number.isFinite(stamp) || new Date(stamp).toISOString().slice(0, 19) !== match[1]) return;
  const duration = milliseconds(params.get("g0.range_input"));
  const fraction = Number((match[2] || "").padEnd(9, "0")) / 1e6;
  const start = stamp + Math.floor(fraction - duration);
  const end = stamp + Math.ceil(fraction);
  if (duration > 0 && start >= -9223372036854 && end <= 9223372036854 && start < end)
    return { start, end };
}

function overviewQuery(params) {
  // VMUI's field selections drive its preview and "Open query" link.
  for (const key of ["field", "stream_field"]) {
    const name = params.get(key);
    if (!name) continue;
    const values = params.getAll(key + "_value");
    return (
      quoteField(name) +
      ":" +
      (values.length ? "in(" + values.map((v) => JSON.stringify(v)).join(", ") + ")" : "*")
    );
  }
  return "*";
}

function columns(raw) {
  try {
    const items = JSON.parse(raw);
    if (
      Array.isArray(items) &&
      items.length <= 100 &&
      items.every((k) => typeof k === "string" && k)
    )
      return [...new Set(items)];
  } catch {
    // An invalid table layout should not prevent reading the query.
  }
  return [];
}

function resultView(params) {
  if (params.get("graph_mode") === "stats") return "stats";
  if (params.get("view") === "table") return "logs";
  if (params.get("view") === "json") return "json";
  return "groups";
}

export function vmuiBookmark(hash) {
  const route = /^#\/(overview\/?)?(?:\?(.*))?$/.exec(hash);
  if (!route) return;
  const params = new URLSearchParams(route[2]);
  let tenant;
  if (params.has("accountID") || params.has("projectID")) {
    const ids = ["accountID", "projectID"].map((k) => params.getAll(k));
    if (ids.some((v) => v.length !== 1 || !/^\d{1,10}$/.test(v[0]) || +v[0] > 4294967295))
      return { error: "The VMUI link needs one valid accountID and projectID. No query was run." };
    tenant = ids.map(([id]) => Number(id)).join(":");
  }
  const range = timeRange(params);
  if (!range) return { error: "Cannot read the VMUI time range. No query was run." };
  const overview = !!route[1];
  const group = params.get("groupBy") || "";
  const display = (params.get("displayFields") || "").split(",").filter(Boolean);
  const limit = params.get("limit");
  const step = milliseconds(params.get("step"));
  const span = range.duration ? range.duration * 1000 : range.end - range.start;
  return {
    tenant,
    settings: {
      ...range,
      query: overview ? overviewQuery(params) : params.get("query")?.trim() || "*",
      view: overview ? "overview" : resultView(params),
      logsHidden: !overview && params.get("hide_logs") === "true",
      visible: columns(params.get("columns")),
      group,
      by: group || "_stream",
      display: display.length && display.length <= 100 ? display : ["_msg"],
      cumulative: params.get("cumulative") === "true",
      ascending: false,
      step: step >= 250 && step <= 604800000 && span / step <= 5000 ? step / 1000 : 0,
      limit: /^\d{1,4}$/.test(limit) && +limit >= 1 && +limit <= 1000 ? +limit : 50,
    },
  };
}
