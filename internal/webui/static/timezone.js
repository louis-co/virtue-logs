// Use the browser's IANA data, not its current offset. An offset is a
// property of a particular instant and can change within a single query.
const local = Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
const formatters = new Map();
export function effectiveZone(zone) {
  return zone === "local" ? local : zone;
}
function formatter(zone) {
  const timeZone = effectiveZone(zone);
  if (!formatters.has(timeZone))
    formatters.set(
      timeZone,
      new Intl.DateTimeFormat("en-GB", {
        timeZone,
        calendar: "iso8601",
        numberingSystem: "latn",
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hourCycle: "h23",
      }),
    );
  return formatters.get(timeZone);
}
export function validZone(zone) {
  if (typeof zone !== "string" || !zone || zone.length > 96 || /^[-+]/.test(zone)) return false;
  try {
    formatter(zone);
    return true;
  } catch {
    return false;
  }
}
const pad = (n) => String(n).padStart(2, "0");
export function wallTime(value, zone) {
  const d = new Date(value);
  if (!Number.isFinite(+d)) return "";
  if (zone === "UTC") return d.toISOString().slice(0, -1);
  const parts = {};
  for (const t of formatter(zone).formatToParts(d)) if (t.type !== "literal") parts[t.type] = t.value;
  return (
    parts.year +
    "-" +
    parts.month +
    "-" +
    parts.day +
    "T" +
    parts.hour +
    ":" +
    parts.minute +
    ":" +
    parts.second +
    "." +
    String(d.getUTCMilliseconds()).padStart(3, "0")
  );
}
export function offsetMillis(value, zone) {
  const d = new Date(value);
  return Date.parse(wallTime(d, zone) + "Z") - d.getTime();
}
export function offsetLabel(value, zone) {
  const n = offsetMillis(value, zone) / 60000;
  return !n
    ? "UTC"
    : "UTC" +
        (n > 0 ? "+" : "−") +
        pad(Math.floor(Math.abs(n) / 60)) +
        ":" +
        pad(Math.floor(Math.abs(n) % 60));
}
export function formatTime(value, mode, zone) {
  const iso = wallTime(value, zone);
  if (!iso) return String(value ?? "");
  if (mode === "long") return iso.replace("T", " ");
  if (mode === "day") return iso.slice(0, 10);
  if (mode === "md") return iso.slice(5, 10).replace("-", "/");
  if (mode === "hm") return iso.slice(11, 16);
  return iso.slice(11);
}
// Examine both sides of the civil date before choosing an offset. A spring
// gap has no inverse, and a repeated local clock reading has two inverses.
export function instants(wall, zone) {
  if (!/^\d{4}-\d\d-\d\dT\d\d:\d\d(?::\d\d(?:\.\d{1,3})?)?$/.test(wall)) return [];
  const raw = Date.parse(wall + "Z");
  if (!Number.isFinite(raw)) return [];
  const expected = new Date(raw).toISOString().slice(0, -1);
  if (!expected.startsWith(wall)) return [];
  const offsets = new Set([-2, -1, 0, 1, 2].map((n) => offsetMillis(raw + n * 86400000, zone)));
  return Array.from(offsets, (x) => raw - x)
    .filter((v) => wallTime(v, zone) === expected)
    .sort((a, b) => a - b);
}
export function endMillis(iso) {
  const ms = Date.parse(iso);
  return ms + (/\.\d{3}\d*[1-9]\d*Z$/.test(iso) ? 1 : 0);
}
