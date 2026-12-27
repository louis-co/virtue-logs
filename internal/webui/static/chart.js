import {
  $,
  app,
  esc,
  count,
  compact,
  fmtTime,
  seriesColor,
  icon,
  data,
  displayedRange,
  bucketOffset,
  chartOnly,
} from "./ui.js";
import { progressiveHits } from "./volume.js";
import { endMillis } from "./timezone.js";
export const steps = [
  1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400, 21600, 43200, 86400, 604800,
];
export const stepLabel = (s) =>
  s >= 86400 ? s / 86400 + "d" : s >= 3600 ? s / 3600 + "h" : s >= 60 ? s / 60 + "m" : s + "s";
export function stepSeconds() {
  if (app.step) return app.step;
  const range = displayedRange();
  const duration = range ? (range[1] - range[0]) / 1000 : app.duration || 604800;
  return (
    steps.find(
      (s) => duration / s <= Math.max(40, Math.min(140, ($("#chart").clientWidth || 900) / 8)),
    ) || 604800
  );
}
function dimensions(n, w, h, maximum) {
  const magnitude = 10 ** Math.floor(Math.log10(maximum || 1));
  const unit =
    maximum <= 4
      ? 1
      : [0.25, 0.3, 0.4, 0.5, 0.6, 0.75, 1, 1.25, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]
          .map((x) => magnitude * x)
          .find((x) => x * 4 >= maximum) || magnitude * 10;
  const max = unit * 4;
  const left = maximum > 999 ? 39 : 31,
    right = 5,
    top = 6,
    bottom = 23,
    width = w - left - right,
    height = h - top - bottom;
  const y = (value) => top + height - (height * value) / max;
  const dx = width / Math.max(1, n);
  return { left, top, width, height, y, dx, max, unit };
}
function grid(d, xs) {
  let content = "";
  for (let j = 0; j <= 4; j++) {
    const y = Math.round(d.y(j * d.unit)) + 0.5;
    content += `<line class="gridline" x1="${d.left}" x2="${d.left + d.width}" y1="${y}" y2="${y}"/><text x="${d.left - 8}" y="${y + 3.6}" text-anchor="end">${compact(j * d.unit)}</text>`;
  }
  if (xs.length) {
    const n = Math.min(xs.length - 1, Math.max(2, Math.floor(d.width / 100)));
    const extent = xs.at(-1) - xs[0];
    for (let i = 0; i <= n; i++) {
      const idx = Math.round((i * (xs.length - 1)) / Math.max(1, n));
      const t = fmtTime(xs[idx], extent > 86400000 ? "md" : extent < 180000 ? "short" : "hm");
      content += `<text x="${d.left + (d.width * i) / Math.max(1, n)}" y="${d.top + d.height + 18}" text-anchor="${i === 0 ? "start" : i === n ? "end" : "middle"}">${esc(extent < 180000 ? t.slice(0, 8) : t)}</text>`;
    }
  }
  return content;
}
const labelOf = (fields) =>
  Object.keys(fields).length
    ? Object.values(fields).join(" · ") || "(empty)"
    : app.group
      ? "Other"
      : "All logs";
export async function fetchHits(params, signal) {
  const step = stepSeconds();
  const request = {
    ...params,
    ignore_pipes: 1,
    step: step + "s",
    field: app.group || undefined,
    offset: bucketOffset(params),
    fields_limit: app.top,
    exact_time_range: 1,
  };
  const publish = (hits, bounds, partial) => {
    if (!signal.aborted) publishHits(hits, bounds, step, partial);
  };
  if (app.live) {
    const result = await data("hits", request, signal);
    return publish(result.hits || [], request, false);
  }
  return progressiveHits(request, step, signal, publish);
}
function publishHits(hits, params, step, partial) {
  app.volumeError = "";
  app.volumePartial = partial;
  app.series = hits.map((s, i) => {
    const name = labelOf(s.fields);
    const overflow = !!app.group && !Object.hasOwn(s.fields, app.group);
    return {
      ...s,
      name: overflow ? "Other (remaining)" : name,
      id: JSON.stringify(s.fields),
      overflow,
      color: overflow ? "var(--slate)" : seriesColor(name, i),
      time: s.timestamps.map((x) => Date.parse(x)),
    };
  });
  app.total = partial ? null : hits.reduce((a, s) => a + s.total, 0);
  app.chartStep = step;
  app.chartStart = params.start ? Date.parse(params.start) : -Infinity;
  app.chartEnd = params.end ? endMillis(params.end) : Infinity;
  drawChart();
}
function svg(w, h, content) {
  return `<svg aria-hidden="true" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}">${content}</svg>`;
}
export function drawChart() {
  const chart = $("#chart"),
    legend = $("#legend");
  const w = chart.clientWidth,
    h = chart.clientHeight;

  $("#event-total").textContent =
    app.total == null ? "" : count(app.total) + (app.total === 1 ? " event" : " events");
  const step = app.chartStep || stepSeconds();
  $("#group").innerHTML =
    `<span>Group by</span> <b class="truncate">${esc(app.group || "None")}</b> ${icon("chevron-down", 13)}`;
  $("#step").innerHTML =
    `${app.step ? "" : "<span>Auto</span>"} ${esc(stepLabel(step))} ${icon("chevron-down", 13)}`;
  $("#chart-hint").hidden = !app.series.length;
  legend.innerHTML = app.series
    .map(
      (s, i) =>
        `<button class="${app.hiddenSeries.has(s.id) ? "off" : ""}" data-action="toggle-series" data-value="${i}" title="Toggle ${esc(s.name)}${s.overflow || !app.group ? "" : " · Shift-click to filter"}" aria-pressed="${!app.hiddenSeries.has(s.id)}"><span class="swatch" style="background:${s.color}"></span><b class="truncate">${esc(s.name)}</b><span>${count(s.total)}</span></button>`,
    )
    .join("");
  if (app.chartHidden && !chartOnly()) {
    chart.hidden = true;
    legend.parentElement.hidden = true;
    return;
  }
  chart.hidden = false;
  legend.parentElement.hidden = false;
  if (app.volumeError) {
    chart.innerHTML = `<div class="compact-empty">${esc(app.volumeError)}<button class="text-btn" data-action="retry-volume">Retry chart</button></div>`;
    app.chart = null;
    return;
  }
  if (!app.series.length) {
    chart.innerHTML = `<div class="compact-empty">${app.total === null ? "Reading log volume…" : "No events in this interval"}</div>`;
    app.chart = null;
    return;
  }
  if (w < 50 || h === 0) return;
  const active = app.series.filter((s) => !app.hiddenSeries.has(s.id));
  const times = app.series[0].time;
  const stride = Math.max(1, Math.ceil(times.length / Math.max(40, Math.floor((w - 36) / 3))));
  if (stride > 1) {
    $("#step").innerHTML =
      `<span>Display</span> ${esc(stepLabel(step * stride))} ${icon("chevron-down", 13)}`;
    $("#step").title = "Displaying " + stride + " buckets of " + stepLabel(step) + " per point";
  } else $("#step").title = "Interval";
  const xs = times.filter((_, i) => i % stride === 0);
  const ys = active.map((s) => {
    const vals = new Array(xs.length).fill(0);
    s.values.forEach((v, i) => {
      vals[Math.floor(i / stride)] += v;
    });
    if (app.cumulative) for (let i = 1; i < vals.length; i++) vals[i] += vals[i - 1];
    return vals;
  });
  const totals = xs.map((_, i) => ys.reduce((sum, values) => sum + values[i], 0));
  const stacked = app.stacked || !app.group;
  const maximum =
    app.chartType === "line" || !stacked
      ? ys.reduce((n, series) => Math.max(n, ...series), 1)
      : Math.max(1, ...totals);
  const d = dimensions(xs.length, w, h, maximum);
  let content = grid(d, xs);
  if (app.chartType === "line") {
    ys.forEach((values, i) => {
      const color = active[i].color;
      const pts = values
        .map((v, j) => (d.left + d.dx * (j + 0.5)).toFixed(2) + "," + d.y(v).toFixed(2))
        .join(" ");
      content += `<polyline points="${pts}" stroke="${color}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" fill="none"/>`;
    });
  } else {
    const gap = Math.min(Math.max(1, d.dx * 0.19), 3),
      width = Math.max(0.75, d.dx - gap);
    for (let j = 0; j < xs.length; j++) {
      let sum = 0;
      let rects = "";
      for (let i = 0; i < ys.length; i++) {
        const y = ys[i][j];
        if (!y) continue;
        if (!stacked) sum = 0;
        const bottom = d.y(sum);
        sum += y;
        const top = d.y(sum);
        const each = stacked ? width : width / ys.length;
        const x = d.left + d.dx * j + gap / 2 + (stacked ? 0 : each * i);
        const rounding =
          !stacked || sum === totals[j] ? Math.min(each / 3, 2.1, (bottom - top) * 0.45) : 0;
        const path = `M${x} ${bottom}V${top + rounding}Q${x} ${top} ${x + rounding} ${top}H${x + each - rounding}Q${x + each} ${top} ${x + each} ${top + rounding}V${bottom}Z`;
        rects += `<path d="${path}" fill="${active[i].color}"/>`;
      }
      content += `<g class="band">${rects}</g>`;
    }
  }
  chart.innerHTML = svg(w, h, content) + '<div class="brush" hidden></div>';
  chart.setAttribute(
    "aria-label",
    (app.volumePartial ? "Partial volume" : count(app.total) + " events") +
      " by " +
      (app.group || "time") +
      " over " +
      xs.length +
      " intervals",
  );
  app.chart = { d, xs, ys, totals, active, step: step * stride };
}

export function bindChart(zoom) {
  const chart = $("#chart"),
    tip = $("#tooltip");
  let drag = null;
  const geometry = () => {
    if (!app.chart) return;
    const { xs, d, step } = app.chart;
    const start = Math.max(app.chartStart, xs[0]),
      end = Math.min(app.chartEnd, xs.at(-1) + step * 1000);
    if (end <= start) return;
    return {
      xs,
      d,
      step,
      start,
      end,
      left: chart.getBoundingClientRect().left + d.left,
      request: app.request,
    };
  };
  const idx = (x, { xs, d, left }) => Math.max(0, Math.min(xs.length - 1, Math.floor((x - left) / d.dx)));
  const fraction = (x, g) => (x - g.left) / g.d.width;
  const cancel = () => {
    drag = null;
    tip.hidden = true;
    const band = $(".brush", chart);
    if (band) band.hidden = true;
  };
  chart.addEventListener("pointerdown", (e) => {
    if (e.button !== 0 || !app.chart) return;
    if (!drag) {
      const g = geometry();
      if (!g) return;
      drag = { g, first: e.clientX, pan: e.shiftKey, points: new Map() };
    }
    if (drag.points.size >= 2) return;
    drag.points.set(e.pointerId, e.clientX);
    if (drag.points.size === 2) {
      const [x, y] = drag.points.values();
      drag.pinch = { distance: Math.max(1, Math.abs(y - x)), center: (x + y) / 2 };
    }
    tip.hidden = true;
    chart.setPointerCapture(e.pointerId);
  });
  chart.addEventListener("pointermove", (e) => {
    if (drag) {
      if (!drag.points.has(e.pointerId)) return;
      if (drag.g.request !== app.request) return cancel();
      drag.points.set(e.pointerId, e.clientX);
      const { d } = drag.g;
      const band = $(".brush", chart);
      if (!band) return;
      if (drag.pinch || drag.pan || Math.abs(drag.first - e.clientX) < 5) {
        band.hidden = true;
        return;
      }
      const from = idx(drag.first, drag.g),
        to = idx(e.clientX, drag.g);
      band.hidden = false;
      band.style.left = d.left + Math.min(from, to) * d.dx + "px";
      band.style.width = (Math.abs(to - from) + 1) * d.dx + "px";
      return;
    }
    const g = geometry();
    if (!g) return;
    const { xs, ys, active, totals, step } = app.chart;
    const i = idx(e.clientX, g);
    const first = Math.max(xs[i], app.chartStart);
    const last = Math.min(xs[i] + step * 1000, app.chartEnd);
    tip.innerHTML =
      `<div class="tip-head">${esc(fmtTime(first, "day"))} · ${fmtTime(first).slice(0, 8)} – ${fmtTime(last).slice(0, 8)}</div>` +
      active
        .map(
          (s, j) =>
            `<div class="tip-row"><span class="swatch" style="background:${s.color}"></span><span>${esc(s.name)}</span><strong>${count(ys[j][i])}</strong></div>`,
        )
        .join("") +
      `<div class="tip-row tip-total">Total<strong>${count(totals[i])}</strong></div>`;
    tip.hidden = false;
    tip.style.left = Math.max(8, Math.min(innerWidth - tip.offsetWidth - 12, e.clientX + 15)) + "px";
    tip.style.top = Math.min(innerHeight - tip.offsetHeight - 12, e.clientY + 10) + "px";
  });
  chart.addEventListener("pointerup", (e) => {
    if (!drag?.points.has(e.pointerId)) return;
    const { points, first, pan, pinch, g } = drag;
    cancel();
    if (g.request !== app.request) return;
    const { start, end, xs, step } = g,
      span = end - start;
    points.set(e.pointerId, e.clientX);
    if (pinch) {
      const [x, y] = points.values();
      const distance = Math.max(1, Math.abs(y - x));
      const center = (x + y) / 2;
      if (Math.abs(distance - pinch.distance) < 5 && Math.abs(center - pinch.center) < 5) return;
      const width = span * Math.min(10, Math.max(0.05, pinch.distance / distance));
      const a = start + fraction(pinch.center, g) * span - fraction(center, g) * width;
      zoom(Math.round(a), Math.round(a + width));
    } else if (pan) {
      if (Math.abs(e.clientX - first) < 5) return;
      const delta = Math.round((span * (first - e.clientX)) / g.d.width);
      zoom(start + delta, end + delta);
    } else {
      const a = idx(first, g),
        b = Math.abs(first - e.clientX) < 5 ? a : idx(e.clientX, g);
      const left = Math.max(start, xs[Math.min(a, b)]),
        right = Math.min(end, xs[Math.max(a, b)] + step * 1000);
      if (right > left) zoom(left, right);
    }
  });
  chart.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      cancel();
      return;
    }
    const g = geometry();
    if (!g || e.altKey || e.ctrlKey || e.metaKey) return;
    const { start, end } = g,
      span = end - start;
    if (e.key === "ArrowLeft" || e.key === "ArrowRight") {
      const delta = Math.round(span / 2) * (e.key === "ArrowLeft" ? -1 : 1);
      zoom(start + delta, end + delta);
    } else if (["+", "=", "-"].includes(e.key)) {
      const change = e.key === "-" ? -span / 2 : span / 4;
      zoom(Math.round(start + change), Math.round(end - change));
    } else return;
    e.preventDefault();
  });
  chart.addEventListener("pointerleave", () => (tip.hidden = true));
  chart.addEventListener("pointercancel", cancel);
  chart.addEventListener("lostpointercapture", (e) => {
    if (drag?.points.has(e.pointerId)) cancel();
  });
  new ResizeObserver(() => requestAnimationFrame(drawChart)).observe(chart);
}
