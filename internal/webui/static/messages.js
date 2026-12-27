import { app, esc, levelKind } from "./ui.js";

export function severity(row) {
  const n = Number(row.severity_number);
  if (Number.isInteger(n) && n >= 1 && n <= 24)
    return ["trace", "debug", "info", "warn", "error", "fatal"][Math.floor((n - 1) / 4)];
  return row.severity_text || row.level || row["log.level"] || row.severity || "";
}
export function severityBadge(row) {
  const value = severity(row);
  return value
    ? `<span class="level ${levelKind(value)}" title="${esc(row.severity_number ? "OTel severity " + row.severity_number : value)}">${esc(value)}</span>`
    : "";
}
// Only handle SGR. Log data must never become arbitrary HTML or CSS.
const palette = [
  "#333944",
  "#cb3545",
  "#178857",
  "#9a640b",
  "#3068d6",
  "#a043b6",
  "#007888",
  "#8b93a4",
  "#727c91",
  "#f15e6b",
  "#24b884",
  "#de982c",
  "#6190ee",
  "#c378e6",
  "#31afc6",
  "#b2b9c9",
];
function color(n) {
  if (n < 16) return palette[n];
  if (n >= 232)
    return (
      "rgb(" +
      Array(3)
        .fill(8 + (n - 232) * 10)
        .join(",") +
      ")"
    );
  const cube = [0, 95, 135, 175, 215, 255];
  return "rgb(" + [36, 6, 1].map((d) => cube[Math.floor((n - 16) / d) % 6]).join(",") + ")";
}
function styleCodes(style, raw) {
  const codes = raw.split(";").map(Number);
  for (let i = 0; i < codes.length; i++) {
    const n = codes[i];
    if (n === 0) style.clear();
    if (n === 1) style.set("font-weight", "700");
    if (n === 3) style.set("font-style", "italic");
    if (n === 4) style.set("text-decoration", "underline");
    if (n === 22) style.delete("font-weight");
    if (n === 23) style.delete("font-style");
    if (n === 24) style.delete("text-decoration");
    if (n === 39) style.delete("color");
    if (n === 49) style.delete("background-color");
    const background = (n >= 40 && n <= 49) || n >= 100;
    const key = background ? "background-color" : "color";
    const base = n - (background ? 10 : 0);
    if (base >= 30 && base < 38) style.set(key, palette[base - 30]);
    if (base >= 90 && base < 98) style.set(key, palette[base - 90 + 8]);
    if (n === 38 || n === 48) {
      const mode = codes[++i];
      const size = mode === 5 ? 1 : mode === 2 ? 3 : 0;
      if (!size) continue;
      const args = codes.slice(i + 1, i + 1 + size);
      i += size;
      if (args.length === size && args.every((v) => v >= 0 && v < 256))
        style.set(key, size === 1 ? color(args[0]) : "rgb(" + args.join(",") + ")");
    }
  }
}
function plain(value) {
  const q = app.query.trim();
  if (/^[\p{L}\p{N}_-]+$/u.test(q))
    return value
      .split(q)
      .map(esc)
      .join("<mark>" + esc(q) + "</mark>");
  return esc(value);
}
function formatted(value) {
  if (!app.links || !value.includes("](")) return plain(value);
  // Intentionally ignore bare URLs, images, autolinks and reference links.
  let html = "",
    start = 0;
  for (const m of value.matchAll(
    /\[([^\[\]\r\n]{1,1024})\]\((https?:\/\/[^\s<>()\u0000-\u001f]{1,4096})\)/gi,
  )) {
    if (m.index > 0 && /[!\\]/.test(value[m.index - 1])) continue;
    let url;
    try {
      url = new URL(m[2]);
    } catch {
      continue;
    }
    if (url.username || url.password || !["https:", "http:"].includes(url.protocol)) continue;
    html +=
      plain(value.slice(start, m.index)) +
      `<a href="${esc(url.href)}" rel="noopener noreferrer" referrerpolicy="no-referrer" target="_blank" title="${esc(url.href)}">${plain(m[1])}</a>`;
    start = m.index + m[0].length;
  }
  return html + plain(value.slice(start));
}
export function message(value) {
  const s = String(value ?? "");
  if (!app.ansi || !s.includes("\x1b")) return formatted(s.replaceAll("\x1b", "␛"));
  const style = new Map();
  const render = (s) => {
    const text = formatted(s.replaceAll("\x1b", "␛"));
    if (!style.size || !s) return text;
    const css = Array.from(style, ([k, v]) => k + ":" + v).join(";");
    return `<span class="sgr" style="${css}">${text}</span>`;
  };
  let start = 0,
    html = "";
  for (const m of s.matchAll(/\x1b\[([\d;]{0,64})m/g)) {
    html += render(s.slice(start, m.index));
    styleCodes(style, m[1]);
    start = m.index + m[0].length;
  }
  return html + render(s.slice(start));
}
