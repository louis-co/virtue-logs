// Slow queries can be explored a window at a time. Always rank across the
// merged buckets, never add up each window's top series or "Other" group.
import { $, app, data, esc, count, fmtTime, action } from "./ui.js";
import { endMillis } from "./timezone.js";
import { splitQuery } from "./syntax.js";

export const timedOut = (e) => e.status === 504 || e.name === "TimeoutError";
const millis = (t) => new Date(t).toISOString();

function windows(params, stepMs) {
  const start = Date.parse(params.start),
    end = endMillis(params.end);
  if (
    !Number.isFinite(start) ||
    !Number.isFinite(end) ||
    stepMs < 1 ||
    end - start < stepMs * 3 ||
    end - start > stepMs * 5000
  )
    return;
  // A nested query inherits the entire HTTP range. Partitioning it could
  // produce a different membership set. A clock-relative selector also
  // needs a fixed evaluation time across all the individual requests.
  const { tokens, pipes } = splitQuery(params.query);
  const boundary = pipes[0]?.start ?? Infinity;
  if (
    tokens.some(
      (t) =>
        t.start < boundary &&
        (t.kind === "pipe" ||
          ["ignore_global_time_filter", "time_offset", "global_filter", "in", "not_in"].includes(
            t.text.toLowerCase(),
          ) ||
          (!params.time && t.text.includes("_time"))),
    )
  )
    return;
  const offset = parseFloat(params.offset) * 1000;
  const base = Math.floor((start + offset) / stepMs) * stepMs - offset;
  const n = Math.ceil((end - base) / stepMs);
  const width = Math.ceil(n / 8);
  const slices = [];
  for (let right = n; right > 0; right -= width) {
    const left = Math.max(0, right - width);
    slices.push({
      start: left === 0 ? params.start : millis(base + left * stepMs),
      end: right === n ? params.end : millis(base + right * stepMs),
      left,
      right,
    });
  }
  return { slices, n, base, stepMs };
}
function merge(plan, accumulator, hits, params, first) {
  const { n, base, stepMs } = plan;
  for (const hit of hits) {
    if (params.field && !Object.hasOwn(hit.fields, params.field)) {
      throw Error(
        "Too many distinct values for a progressive breakdown. Narrow the interval or remove grouping.",
      );
    }
    const key = params.field ? hit.fields[params.field] : "";
    let group = accumulator.get(key);
    if (!group) {
      if ((accumulator.size + 1) * n > 2_000_000 || accumulator.size >= 5000)
        throw Error("Too many series. Narrow the time range or remove grouping.");
      group = { key, fields: hit.fields, values: new Float64Array(n), total: 0 };
      accumulator.set(key, group);
    }
    for (let i = 0; i < hit.timestamps.length; i++) {
      const j = (Date.parse(hit.timestamps[i]) - base) / stepMs;
      if (!Number.isInteger(j) || j < first || j >= n)
        throw Error("The server returned misaligned time buckets.");
      group.values[j] += hit.values[i];
      group.total += hit.values[i];
    }
  }
  const all = Array.from(accumulator.values()).sort(
    (a, b) => b.total - a.total || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0),
  );
  const limit = params.fields_limit;
  const times = Array.from({ length: n - first }, (_, i) => millis(base + (first + i) * stepMs));
  if (all.length > limit) {
    const remaining = { fields: {}, values: new Float64Array(n), total: 0 };
    for (const s of all.splice(limit)) {
      remaining.total += s.total;
      for (let j = first; j < n; j++) remaining.values[j] += s.values[j];
    }
    all.push(remaining);
  }
  return all.map((s) => ({
    fields: s.fields,
    values: Array.from(s.values.subarray(first)),
    total: s.total,
    timestamps: times,
  }));
}
function progress(text, part, parts, range) {
  const status = $("#hit-status");
  status.hidden = false;
  status.innerHTML = `<progress max="${parts}" ${part ? "value=" + part : ""}></progress>
    <span class="truncate" title="${esc(text)}">${esc(text)}</span>
    ${range ? action("hit-focus", "Explore loaded", "zoom-in", JSON.stringify(range), "text-btn") : ""}
    ${action("hit-stop", "Stop chart", "square", "", "text-btn")}`;
}
export function resetProgress() {
  app.loadHits?.abort();
  app.loadHits = null;
  app.volumeError = "";
  app.volumePartial = false;
  $("#hit-status").hidden = true;
}
export async function progressiveHits(params, step, signal, publish) {
  const plan = windows(params, step * 1000);
  const controller = new AbortController();
  app.loadHits = controller;
  const stop = () => controller.abort();
  signal.addEventListener("abort", stop, { once: true });
  const first = new AbortController();
  controller.signal.addEventListener("abort", () => first.abort(), { once: true });
  const slow = setTimeout(() => {
    if (!controller.signal.aborted) progress("Reading log volume…", 0, 1);
  }, 800);
  const split = plan ? setTimeout(() => first.abort(), 3000) : null;
  controller.split = () => {
    if (plan) first.abort();
  };
  try {
    let payload;
    try {
      payload = await data("hits", params, first.signal);
    } catch (e) {
      if (controller.signal.aborted || !plan || (!first.signal.aborted && !timedOut(e))) throw e;
    } finally {
      clearTimeout(slow);
      clearTimeout(split);
    }
    if (controller.signal.aborted) return;
    if (payload) {
      publish(payload.hits || [], params, false);
      return;
    }
    const { slices } = plan;
    const groups = new Map();
    progress("Reading recent intervals first…", 0, slices.length);
    for (const [i, slice] of slices.entries()) {
      const window = await data(
        "hits",
        { ...params, start: slice.start, end: slice.end, fields_limit: 2000 },
        controller.signal,
      );
      if (controller.signal.aborted) return;
      const hits = merge(plan, groups, window.hits || [], params, slice.left);
      const partial = i + 1 < slices.length;
      publish(hits, { ...params, start: slice.start }, partial);
      if (partial) {
        const total = hits.reduce((n, s) => n + s.total, 0);
        progress(
          i +
            1 +
            "/" +
            slices.length +
            " intervals · " +
            count(total) +
            " events since " +
            fmtTime(slice.start, "long"),
          i + 1,
          slices.length,
          [Date.parse(slice.start), endMillis(params.end)],
        );
      }
    }
  } catch (e) {
    if (!controller.signal.aborted) throw e;
    if (!signal.aborted) throw Error("Chart cancelled");
  } finally {
    clearTimeout(slow);
    clearTimeout(split);
    signal.removeEventListener("abort", stop);
    if (app.loadHits === controller) {
      app.loadHits = null;
      $("#hit-status").hidden = true;
    }
  }
}
