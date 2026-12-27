import { $, app, count, download, esc, fmtTime, icon, seriesColor, skeleton, toast } from "./ui.js";

// Keep the numeric string in exports. The range API represents NaN and
// infinities as strings, and a missing bucket is different from zero.
const number = (v) => (v == null || v === "" || !Number.isFinite(+v) ? null : +v);
const labelNumber = (v) => {
  if (v == null) return "—";
  if (v !== 0 && (Math.abs(v) < 0.0001 || Math.abs(v) >= 1e8)) return v.toExponential(2);
  return v.toLocaleString("en-US", { maximumSignificantDigits: 6 });
};
const maxLines = 12,
  pageSize = 100;
const csv = (v) => '"' + String(v).replaceAll('"', '""') + '"';
function labelsOf(metric) {
  const { __name__: name, ...labels } = metric;
  return { name, labels };
}
export function exportStats(format, name) {
  if (!app.statsRows?.length) return toast("No samples to export");
  const isCSV = format === "csv";
  const chunks = isCSV ? ["_time,metric,labels,value\r\n"] : [];
  let buffer = "";
  for (const series of app.statsRows) {
    const { name, labels } = labelsOf(series.metric);
    const identity = isCSV ? csv(name) + "," + csv(JSON.stringify(labels)) : "";
    for (const [ts, value] of series.values) {
      const _time = new Date(ts * 1000).toISOString();
      buffer += isCSV
        ? `${_time},${identity},${csv(value)}\r\n`
        : JSON.stringify({ _time, metric: name, labels, value }) + "\n";
      if (buffer.length >= 128 * 1024) {
        chunks.push(buffer);
        buffer = "";
      }
    }
  }
  chunks.push(buffer);
  download(new Blob(chunks, { type: isCSV ? "text/csv;charset=utf-8" : "application/x-ndjson" }), name);
  toast("Sample export ready");
}

const identity = (s) => JSON.stringify(Object.entries(s.metric).sort(([a], [b]) => a.localeCompare(b)));
function makeSeries(s, i) {
  const { name, labels } = labelsOf(s.metric);
  const tags = Object.entries(labels)
    .map(([k, v]) => k + "=" + JSON.stringify(v))
    .join(", ");
  const title = name + (tags ? " · " + tags : "");
  let min = null,
    max = null,
    samples = 0;
  for (const [, raw] of s.values) {
    const v = number(raw);
    if (v == null) continue;
    min = min === null ? v : Math.min(min, v);
    max = max === null ? v : Math.max(max, v);
    samples++;
  }
  const raw = s.values.at(-1)?.[1];
  return { ...s, index: i, id: identity(s), title, min, max, samples, latest: number(raw), raw };
}
let state;
function prepare(data) {
  if (state?.data === data) return;
  const series = data.map(makeSeries);
  const same = state && state.query === app.statsQuery && state.scope === app.statsScope;
  const active =
    same && state.custom
      ? new Set(series.filter((s) => state.active.has(s.id)).map((s) => s.id))
      : new Set(series.slice(0, maxLines).map((s) => s.id));
  state = {
    data,
    series,
    active,
    query: app.statsQuery,
    scope: app.statsScope,
    custom: same && state.custom,
    order: same ? state.order : "",
    desc: same && state.desc,
    page: same ? state.page : 0,
    filter: same ? state.filter : "",
  };
}
export function clearStats() {
  state = undefined;
  $("#tooltip").hidden = true;
}
function activeSeries() {
  return state.series.filter((s) => state.active.has(s.id));
}
function lineColor(i) {
  return i < 8 ? seriesColor("", i, "stats") : ["#ce7397", "#759433", "#cf8048", "#8868d9"][i - 8];
}
function drawTable() {
  const root = $(".stats-data");
  if (!root) return;
  const colors = new Map(activeSeries().map((s, i) => [s.id, lineColor(i)]));
  const { filter, order, desc } = state;
  const visible = state.series.filter(
    (s) => !filter || s.title.toLowerCase().includes(filter.toLowerCase()),
  );
  if (order)
    visible.sort((a, b) => {
      const x = a[order],
        y = b[order];
      if (x == null || y == null) return +(x == null) - +(y == null);
      return (desc ? -1 : 1) * (typeof x === "string" ? x.localeCompare(y) : x - y);
    });
  state.page = Math.max(0, Math.min(state.page, Math.ceil(visible.length / pageSize) - 1));
  const offset = state.page * pageSize;
  const page = visible.slice(offset, offset + pageSize);
  const head = [
    ["title", "Series"],
    ["samples", "Samples"],
    ["min", "Min"],
    ["max", "Max"],
    ["latest", "Latest"],
  ]
    .map(
      ([key, title]) =>
        `<th scope="col" aria-sort="${order === key ? (desc ? "descending" : "ascending") : "none"}"><button data-action="stat-sort" data-value="${key}">${title}${order === key ? icon(desc ? "arrow-down" : "arrow-up", 12) : ""}</button></th>`,
    )
    .join("");
  const body = page
    .map((s) => {
      const active = colors.has(s.id);
      const last = s.latest == null ? "—" : labelNumber(s.latest);
      return `<tr><td><button class="stat-toggle" role="checkbox" aria-checked="${active}" aria-label="Plot ${esc(s.title)}" title="Toggle series · Shift-click to isolate" data-action="stat-toggle" data-value="${s.index}" style="--series:${colors.get(s.id) || "var(--line)"}">${icon("check", 12)}</button></td><td><button class="stat-name" title="${esc(s.title)} · Plot only this series" data-action="stat-only" data-value="${s.index}"><span class="truncate">${esc(s.title)}</span></button></td><td title="${s.samples} finite samples out of ${s.values.length}">${count(s.samples)}</td><td title="${s.min ?? ""}">${labelNumber(s.min)}</td><td title="${s.max ?? ""}">${labelNumber(s.max)}</td><td title="${esc(s.raw)}">${last}</td></tr>`;
    })
    .join("");
  root.innerHTML =
    `<table class="log-table stats-table"><colgroup><col width="35"><col><col width="90"><col width="98"><col width="98"><col width="112"></colgroup><thead><tr><th aria-label="Visibility"></th>${head}</tr></thead><tbody>${body}</tbody></table>` +
    (page.length ? "" : '<p class="compact-empty">No matching series</p>');
  const status = $(".stat-count");
  status.textContent = count(colors.size) + " of " + count(state.series.length) + " plotted";
  $(".stat-pages").innerHTML =
    visible.length <= pageSize
      ? ""
      : `<span>${count(offset + 1)}–${count(offset + page.length)} of ${count(visible.length)}</span><button class="icon-btn" data-action="stat-prev" aria-label="Previous series" ${offset === 0 ? "disabled" : ""}>${icon("chevron-left")}</button><button class="icon-btn" data-action="stat-next" aria-label="Next series" ${offset + page.length === visible.length ? "disabled" : ""}>${icon("chevron-right")}</button>`;
}
export function statsAction(action, value, e) {
  if (!state || app.statsRows !== state.data) return;
  const s = state.series[+value];
  switch (action) {
    case "stat-reset":
      state.active = new Set(state.series.slice(0, maxLines).map((s) => s.id));
      state.custom = false;
      break;
    case "stat-toggle":
    case "stat-only":
      if (!s) return;
      if (action === "stat-only" || e.shiftKey) state.active = new Set([s.id]);
      else if (state.active.has(s.id)) state.active.delete(s.id);
      else if (state.active.size >= maxLines)
        return toast("Hide a series first. Up to 12 can be plotted.");
      else state.active.add(s.id);
      state.custom = true;
      break;
    case "stat-sort":
      state.desc = state.order === value ? !state.desc : value !== "title";
      state.order = value;
      state.page = 0;
      break;
    case "stat-prev":
      state.page--;
      break;
    case "stat-next":
      state.page++;
      break;
    default:
      return;
  }
  drawTable();
  drawPlot();
  if (e.detail === 0)
    document.querySelector(`[data-action="${action}"][data-value="${CSS.escape(value)}"]`)?.focus();
}

// Scale in normalized units so a range that spans large signed values
// cannot overflow during subtraction. Include a visible zero crossing.
function yScale(lines, height) {
  let lo = 0,
    hi = 0;
  for (const s of lines) {
    if (s.min != null) lo = Math.min(lo, s.min);
    if (s.max != null) hi = Math.max(hi, s.max);
  }
  if (lo === hi) hi = 1;
  const magnitude = Math.max(Math.abs(lo), Math.abs(hi));
  const scale = 10 ** Math.floor(Math.log10(magnitude)) || magnitude;
  const span = hi / scale - lo / scale;
  const unit = [0.25, 0.5, 1, 2, 2.5, 4, 5, 10].find((n) => n >= span / 4);
  const a = Math.floor(lo / scale / unit),
    b = Math.ceil(hi / scale / unit);
  const y = (v) => 10 + ((height - 36) * (b - v / scale / unit)) / (b - a);
  const ticks = [];
  for (let i = a; i <= b; i++) {
    const value = i * unit * scale;
    if (Number.isFinite(value)) ticks.push({ value, label: labelNumber(value), y: y(value) });
  }
  return { ticks, y };
}
function findValue(values, ts) {
  let lo = 0,
    hi = values.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (Math.round(values[mid][0] * 1000) < ts) lo = mid + 1;
    else hi = mid;
  }
  const v = values[lo];
  return v && Math.round(v[0] * 1000) === ts ? v[1] : null;
}
// Preserve first, last and extrema from dense pixel columns. Never link
// across skipped samples or explicit NaN buckets.
function plotLine(series, color, x, y, step) {
  const small = series.values.length <= 350;
  let path = "",
    circles = "",
    previous,
    column,
    kept = [];
  const flush = () => {
    if (!kept.length) return;
    const ordered = [...new Set(kept)].sort((a, b) => a.t - b.t);
    for (const p of ordered) {
      const px = x(p.t).toFixed(2),
        py = y(p.v).toFixed(2);
      path += (previous == null ? "M" : "L") + px + "," + py;
      if (previous == null) path += "h0.01";
      if (small)
        circles += `<circle cx="${px}" cy="${py}" r="${series.values.length < 45 ? 2.7 : 1.6}" fill="${color}"/>`;
      previous = p.t;
    }
    kept = [];
  };
  let last;
  for (const [seconds, raw] of series.values) {
    const t = Math.round(seconds * 1000),
      v = number(raw);
    const split = v == null || (last != null && t - last > step + 0.1);
    const pixel = Math.floor(x(t));
    if (split || small || pixel !== column) flush();
    if (split) previous = undefined;
    if (v == null) {
      last = undefined;
      continue;
    }
    const p = { t, v };
    if (!kept.length) kept = [p, p, p, p];
    else {
      if (v < kept[1].v) kept[1] = p;
      if (v > kept[2].v) kept[2] = p;
      kept[3] = p;
    }
    column = pixel;
    last = t;
  }
  flush();
  return `<path class="stat-line" d="${path}" fill="none" stroke="${color}" stroke-linecap="round" stroke-linejoin="round" stroke-width="1.9"/>${circles}`;
}
let zoom;
export function bindStats(onZoom) {
  zoom = onZoom;
  new ResizeObserver(() =>
    requestAnimationFrame(() => {
      if (app.view === "stats" && app.statsRows && state?.data === app.statsRows) drawPlot();
    }),
  ).observe($("#rows"));
}
function drawPlot() {
  const node = $(".stats-plot"),
    tip = $("#tooltip");
  if (!node) return;
  tip.hidden = true;
  const width = node.clientWidth,
    height = node.clientHeight;
  if (width < 60 || height < 60) return;
  const lines = activeSeries();
  if (!lines.length || lines.every((s) => !s.samples)) {
    node.innerHTML = `<div class="compact-empty">${lines.length ? "No finite samples in these series" : "Choose a series below to plot"}</div>`;
    node.onpointermove = node.onclick = node.onkeydown = null;
    node.removeAttribute("tabindex");
    return;
  }
  const { ticks, y } = yScale(lines, height);
  const left = Math.max(32, Math.min(92, 12 + Math.max(...ticks.map((t) => t.label.length)) * 6.4));
  const right = width - 8;
  const step = app.statsStep * 1000;
  const boundedStart = Date.parse(app.bounds?.start),
    boundedEnd = Date.parse(app.bounds?.end);
  let first = Infinity,
    last = -Infinity;
  for (const s of lines)
    if (s.values.length) {
      first = Math.min(first, Math.round(s.values[0][0] * 1000));
      last = Math.max(last, Math.round(s.values.at(-1)[0] * 1000));
    }
  if (Number.isFinite(boundedStart)) first = Math.min(first, Math.floor(boundedStart / step) * step);
  if (Number.isFinite(boundedEnd)) last = Math.max(last, Math.floor((boundedEnd - 1) / step) * step);
  const n = Math.max(1, Math.round((last - first) / step) + 1);
  const x = (t) => left + ((right - left) * ((t - first) / step + 0.5)) / n;
  let grid = "";
  for (const tick of ticks) {
    const yy = Math.round(tick.y) + 0.5;
    grid += `<line class="gridline ${tick.value === 0 ? "zero" : ""}" x1="${left}" x2="${right}" y1="${yy}" y2="${yy}"/><text x="${left - 7}" y="${yy + 3.6}" text-anchor="end">${tick.label}</text>`;
  }
  const divisions = Math.min(n - 1, Math.max(1, Math.floor((right - left) / 100)));
  for (let i = 0; i <= divisions; i++) {
    const t = first + Math.round(((n - 1) * i) / Math.max(1, divisions)) * step;
    const mode = last - first >= 86400000 ? "md" : last - first < 180000 ? "short" : "hm";
    const label = fmtTime(t, mode).slice(0, 8);
    const anchor = !divisions ? "middle" : !i ? "start" : i === divisions ? "end" : "middle";
    grid += `<text x="${x(t)}" y="${height - 6}" text-anchor="${anchor}">${esc(label)}</text>`;
  }
  const curves = lines.map((s, i) => plotLine(s, lineColor(i), x, y, step)).join("");
  node.innerHTML = `<svg aria-hidden="true" width="${width}" height="${height}">${grid}${curves}<line class="crosshair" y1="8" y2="${height - 25}" visibility="hidden"/></svg>`;
  const cross = $(".crosshair", node);
  node.tabIndex = 0;
  const locate = (e) =>
    Math.max(
      0,
      Math.min(
        n - 1,
        Math.floor(((e.clientX - node.getBoundingClientRect().left - left) * n) / (right - left)),
      ),
    );
  let idx;
  function inspect(i) {
    idx = i;
    const t = first + i * step;
    cross.setAttribute("x1", x(t));
    cross.setAttribute("x2", x(t));
    cross.setAttribute("visibility", "visible");
    const values = lines.map((s, i) => {
      const v = findValue(s.values, t);
      return `<div class="tip-row"><span class="swatch" style="background:${lineColor(i)}"></span><span class="truncate">${esc(s.title)}</span><strong>${v == null ? "—" : number(v) == null ? esc(v) : labelNumber(+v)}</strong></div>`;
    });
    tip.innerHTML = `<div class="tip-head">${esc(fmtTime(t, "long"))}</div>${values.join("")}`;
    tip.hidden = false;
    const r = node.getBoundingClientRect(),
      left = r.left + x(t);
    tip.style.left =
      Math.max(
        8,
        Math.min(
          innerWidth - tip.offsetWidth - 8,
          left + tip.offsetWidth + 20 < innerWidth ? left + 12 : left - tip.offsetWidth - 12,
        ),
      ) + "px";
    tip.style.top = Math.max(8, Math.min(innerHeight - tip.offsetHeight - 12, r.top + 14)) + "px";
  }
  function hide() {
    cross.setAttribute("visibility", "hidden");
    tip.hidden = true;
  }
  function open(i) {
    hide();
    const start = first + i * step;
    const a = Number.isFinite(boundedStart) ? Math.max(start, boundedStart) : start;
    const b = Number.isFinite(boundedEnd) ? Math.min(start + step, boundedEnd) : start + step;
    if (b > a) zoom(a, b);
  }
  node.onpointermove = (e) => inspect(locate(e));
  node.onpointerleave = node.onblur = hide;
  node.onclick = (e) => open(locate(e));
  node.onkeydown = (e) => {
    if (e.key === "Escape") hide();
    else if (e.key === "Enter") open(idx ?? 0);
    else if (e.key === "ArrowRight" || e.key === "ArrowLeft") {
      e.preventDefault();
      inspect(Math.max(0, Math.min(n - 1, idx == null ? 0 : idx + (e.key === "ArrowRight" ? 1 : -1))));
    }
  };
}
export function renderStats() {
  const root = $("#rows"),
    series = app.statsRows;
  if (!series) {
    root.innerHTML = skeleton();
    return;
  }
  if (!series.length) {
    root.innerHTML = '<div class="empty">No metric samples. Try a different time range.</div>';
    return;
  }
  prepare(series);
  root.innerHTML = `<div class="stats-plot" role="group" aria-label="Metric samples over time. Use arrow keys to inspect and Enter to zoom."></div>
  <div class="stats-controls"><span class="stat-count"></span><button class="text-btn" data-action="stat-reset">Reset</button><span class="grow"></span><span class="stat-pages"></span><input type="search" aria-label="Find a series" placeholder="Find a series…" id="find-series" value="${esc(state.filter)}"></div><div class="stats-data"></div>`;
  $("#find-series").addEventListener("input", (e) => {
    state.page = 0;
    state.filter = e.target.value;
    drawTable();
  });
  drawTable();
  drawPlot();
}
