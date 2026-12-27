// Overview deliberately uses the public LogsQL API. Each card shows its
// actual query and can be opened in the editor with exactly the same bounds.
import { app, esc, count, size, tiny, rowData, eq, fmtTime } from "./ui.js";
import { addStage, splitQuery } from "./syntax.js";

const errorFilter = ["level", "severity", "severity_text", "log.level", "priority"]
  .map((k) => k + ':~"(?i)^(err|fatal|crit|alert|emerg|panic|severe)"')
  .join(" OR ");
const measure = "pack_json as __ov_record | len(__ov_record) as __ov_bytes";
const normalize = "copy _msg as __ov_pattern | collapse_nums at __ov_pattern prettify";
const binStarts = [0, 256, 512, 1024, 4096, 16384, 65536];
const bins = binStarts.map((lower, i) => {
  const upper = binStarts[i + 1];
  const predicate = "__ov_bytes:" + (upper ? "range[" + lower + "," + upper + ")" : ">=" + lower);
  const name = !lower
    ? "Under " + size(upper)
    : upper
      ? size(lower) + " to <" + size(upper)
      : size(lower) + " and up";
  return { name, predicate };
});
const summary =
  measure +
  " | stats count() events, count() if (" +
  errorFilter +
  ") errors, sum(__ov_bytes) volume, max(__ov_bytes) largest, quantile(0.95,__ov_bytes) p95, " +
  bins.map(({ predicate }, i) => "count() if (" + predicate + ") b" + i).join(", ");
const streams = "stats by (_stream_id, _stream) count() hits";
const tasks = {
  summary,
  top: streams + " | total_stats count() streams | sort by (hits desc, _stream) limit 8",
  rare: streams + " | hits:<=2 | total_stats count() streams | sort by (hits, _stream) limit 8",
  patterns: normalize + " | top 8 by (__ov_pattern)",
  distinct: streams + ", count_uniq(_msg) messages | sort by (messages desc, _stream) limit 8",
};
function prior(params, selector) {
  if (!params.start || !params.end) return;
  // An explicit time constraint in the selector would also limit a
  // shifted request. Showing a fictitious drop to zero is misleading.
  if (splitQuery(selector).tokens.some((t) => t.text === "_time" || /^["'`]_time["'`]$/.test(t.text)))
    return;
  const start = Date.parse(params.start),
    end = Date.parse(params.end);
  const from = 2 * start - end;
  if (end <= start || !Number.isFinite(from) || from < -9223372036854) return;
  return { start: new Date(from).toISOString(), end: params.start };
}
export async function fetchOverview(params, signal, onChange) {
  const boundary = splitQuery(params.query).pipes[0]?.start;
  const selector = params.query.slice(0, boundary).trim() || "*";
  const previous = prior(params, selector);
  const overview = {
    selector,
    hasPipes: boundary != null,
    previous,
    queries: {},
    results: {},
    errors: {},
  };
  const queue = Object.entries(tasks);
  if (previous) queue.splice(2, 0, ["prior", "stats count() events"]);
  for (const [key, stage] of queue) overview.queries[key] = addStage(selector, stage);
  function publish() {
    // A rewrite clears the shared display cache. Only this read can refill it.
    if (signal.aborted) return;
    app.overview = overview;
    onChange();
  }
  publish();
  // Bound fan-out. A failed high-cardinality breakdown needn't suppress
  // the other panels or masquerade as an empty result.
  async function worker() {
    while (!signal.aborted && queue.length) {
      const [key] = queue.shift();
      try {
        const rows = await rowData(
          { ...params, ...(key === "prior" && previous), query: overview.queries[key] },
          signal,
        );
        if (signal.aborted) return;
        overview.results[key] = rows;
      } catch (e) {
        if (signal.aborted) return;
        overview.errors[key] = e.message;
      }
      publish();
    }
  }
  await Promise.all([worker(), worker()]);
}
const percent = (value, all) =>
  all ? ((100 * value) / all).toLocaleString("en-US", { maximumFractionDigits: 1 }) + "%" : "—";
function metric(title, value, detail, query = "") {
  const html = `<span>${esc(title)}</span><strong>${esc(value)}</strong><small>${esc(detail)}</small>`;
  return query
    ? `<button data-action="overview-logs" data-value="${esc(query)}" title="Inspect ${esc(title.toLowerCase())}">${html}</button>`
    : `<div>${html}</div>`;
}
function metrics({ results: r, errors, previous, selector }) {
  const current = r.summary?.[0],
    events = Number(current?.events),
    errorsCount = Number(current?.errors);
  const last = Number(r.prior?.[0]?.events);
  let delta = previous ? "Reading prior interval…" : "Selected interval";
  if (errors.prior) delta = "Prior interval unavailable";
  else if (Number.isFinite(last) && Number.isFinite(events)) {
    const change = last
      ? (events > last ? "+" : events < last ? "−" : "") + percent(Math.abs(events - last), last)
      : "";
    delta = [change, "vs " + count(last) + " prior"].filter(Boolean).join(" ");
  }
  const n = (key) => (r[key] ? count(r[key][0]?.streams || 0) : "—");
  return `<div class="overview-metrics">
    ${metric("Events", current ? count(events) : "—", delta, selector)}
    ${metric("Active streams", n("top"), n("rare") + " with 1–2 events", app.overview.queries.top)}
    ${metric("Errors & critical", current ? count(errorsCount) : "—", events ? percent(errorsCount, events) + " of events" : "Severity matches", addStage(selector, "filter " + errorFilter))}
    ${metric("JSON volume", current ? size(Number(current.volume) || 0) : "—", events ? size(+current.p95) + " p95 per event" : "UTF-8 bytes", app.overview.queries.summary)}
    </div>`;
}
function bar(label, n, max, action, value, detail = "", color = "var(--chart)") {
  const ratio = max ? Math.min(100, (100 * n) / max) : 0;
  return `<button class="overview-bar" data-action="${action}" data-value="${esc(value)}" title="${esc(label)} · ${count(n)}${esc(detail)}">
  <span class="truncate">${esc(label)}</span><b>${count(n)}</b><i style="--n:${ratio.toFixed(3)}%;--color:${color}"></i></button>`;
}
function rows(key, records, selector) {
  if (key === "summary") {
    const s = records[0];
    if (!Number(s?.events)) return "";
    const max = Math.max(...bins.map((_, i) => +s["b" + i]));
    return (
      bins
        .map(({ name, predicate }, i) =>
          bar(
            name,
            +s["b" + i],
            max,
            "overview-logs",
            addStage(selector, measure + " | " + predicate + " | delete __ov_record"),
            "",
            "var(--teal)",
          ),
        )
        .join("") + `<div class="overview-note">Largest event · ${esc(size(+s.largest))}</div>`
    );
  }
  const column = key === "distinct" ? "messages" : "hits";
  return records
    .map((r) => {
      if (key === "patterns") {
        const pattern = r.__ov_pattern || "";
        const query = addStage(
          selector,
          normalize + " | " + eq("__ov_pattern", pattern) + " | delete __ov_pattern",
        );
        return bar(pattern || "(empty)", +r.hits, +records[0].hits, "overview-logs", query);
      }
      const id = /^[a-f0-9]{48}$/i.test(r._stream_id) ? r._stream_id : "";
      const query = id
        ? addStage(selector, "filter _stream_id:" + JSON.stringify(id))
        : app.overview.queries[key];
      return bar(
        r._stream || "(unlabelled)",
        +r[column],
        +records[0][column],
        "overview-logs",
        query,
        key === "distinct" ? " distinct messages across " + count(r.hits) + " events" : " events",
        key === "rare" ? "var(--amber)" : key === "distinct" ? "var(--teal)" : "var(--chart)",
      );
    })
    .join("");
}
const cards = [
  ["top", "Busiest streams", "Events"],
  ["summary", "Event size", "Packed JSON · events"],
  ["patterns", "Repeated message patterns", "Numbers collapsed · events"],
  ["rare", "Quiet streams", "1–2 events"],
  ["distinct", "Most varied streams", "Distinct messages"],
];
export function renderOverview(root) {
  const state = app.overview;
  if (!state) {
    root.replaceChildren();
    return;
  }
  const { queries, selector, results, errors } = state;
  const top = root.scrollTop;
  const focus = root.contains(document.activeElement) ? document.activeElement : null;
  const since = state.previous
    ? "Previous interval · " +
      fmtTime(state.previous.start, "long") +
      " – " +
      fmtTime(state.previous.end, "long")
    : "";
  root.innerHTML = `<div class="overview">
    ${state.hasPipes ? '<p class="overview-warning">Showing matching events before the first pipe. Opening a breakdown replaces the pipeline.</p>' : ""}
    ${metrics(state)}
    ${since ? `<p class="overview-comparison">${esc(errors.prior || since)}</p>` : ""}
    <div class="overview-cards">${cards
      .map(([key, title, detail]) => {
        const items = results[key];
        const body = errors[key]
          ? `<p role="alert">${esc(errors[key])}</p>`
          : items
            ? rows(key, items, selector) ||
              `<p>${key === "rare" ? "No streams with just one or two events" : "No matching events"}</p>`
            : '<p role="status">Reading events…</p>';
        return `<section data-card="${key}"><header><h3>${title}</h3><span>${detail}</span>${tiny("overview-logs", "Open query for " + title, "arrow-up-right", queries[key])}</header>${body}</section>`;
      })
      .join("")}</div></div>`;
  root.scrollTop = top;
  if (focus)
    Array.from(root.querySelectorAll("[data-action]"))
      .find((b) => b.dataset.value === focus.dataset.value)
      ?.focus({ preventScroll: true });
}
export function overviewCaption() {
  const s = app.overview;
  if (!s) return "";
  const n = Object.keys(s.errors).length;
  return `<span class="truncate">${n ? count(n) + " unavailable · " : ""}Full interval · ${esc(s.selector)}</span>${app.lastRun ? tiny("copy-overview", "Copy summary as JSON", "copy") : ""}`;
}
