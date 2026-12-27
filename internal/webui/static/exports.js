import {
  $,
  app,
  count,
  size,
  esc,
  action,
  item,
  modal,
  menu,
  post,
  download,
  copy,
  toast,
} from "./ui.js";
import { exportStats } from "./stats.js";
import { displayEntries } from "./groups.js";
import { columns } from "./results.js";

const baseName = () => "open-vlogs-" + new Date().toISOString().slice(0, 10);
const nameFor = (input, format) => {
  const name = String(input || "")
    .replace(/[<>:"/\\|?*\u0000-\u001f]/g, "-")
    .replace(/\.(ndjson|jsonl?|csv)$/i, "")
    .trim()
    .replace(/^\.+|\.+$/g, "")
    .slice(0, 128);
  return (name || baseName()) + "." + format;
};
const typeOf = (f) =>
  f === "csv" ? "text/csv;charset=utf-8" : f === "json" ? "application/json" : "application/x-ndjson";
const quote = (s) => '"' + String(s).replaceAll('"', '""') + '"';
const lines = (rows) => rows.map((row) => JSON.stringify(row)).join("\n");
function pageRows(selected) {
  if (!selected || app.view === "json") return app.rows;
  if (app.view === "groups") return app.rows.map((row) => Object.fromEntries(displayEntries(row)));
  const keys = columns(app.rows);
  return app.rows.map((row) =>
    Object.fromEntries(keys.filter((k) => Object.hasOwn(row, k)).map((k) => [k, row[k]])),
  );
}
function pageBlob(format, selected) {
  const rows = pageRows(selected);
  const mime = { type: typeOf(format) };
  if (format === "json") return new Blob([JSON.stringify(rows, null, 2) + "\n"], mime);
  if (format === "csv") {
    const fields =
      selected && app.view === "logs"
        ? columns(app.rows)
        : Array.from(new Set(rows.flatMap((row) => Object.keys(row))));
    const header = fields.map(quote).join(",") + "\r\n";
    return new Blob(
      [
        header,
        ...rows.map(
          (row) => fields.map((k) => quote(Object.hasOwn(row, k) ? row[k] : "")).join(",") + "\r\n",
        ),
      ],
      mime,
    );
  }
  return new Blob([lines(rows), rows.length ? "\n" : ""], mime);
}
export function exportMenu(button) {
  if (app.view === "overview")
    return menu(
      button,
      item("save-overview", "Download overview JSON", "", "", "file-json") +
        item("copy-overview", "Copy overview", "", "", "copy"),
      { width: 245 },
    );
  const stats = app.view === "stats";
  const list = (format, name, icon) =>
    item("download", "Download " + (stats ? "samples as " : "") + name, format, false, icon);
  return menu(
    button,
    (stats ? "" : '<p class="download-heading">Full query</p>') +
      list("ndjson", "JSON Lines", "file-json") +
      list("csv", "CSV", "table") +
      (stats
        ? ""
        : '<hr><p class="download-heading">Current page · ' +
          count(app.rows.length) +
          " rows</p>" +
          item("page-download", "Displayed fields as JSON", "json", false, "braces") +
          item("page-download", "Displayed fields as CSV", "csv", false, "columns-3")) +
      item("copy-results", stats ? "Copy all series" : "Copy displayed fields", "", false, "copy") +
      (stats ? "" : "<hr>" + item("export-options", "Export options…", "", false, "settings-2")),
    { width: 267 },
  );
}
export function exportOptions() {
  const picker = typeof window.showSaveFilePicker === "function";
  const query = app.lastRun;
  const partial = !$("#partial").hidden;
  const d = modal(
    "Export events",
    `<label>File name<input id="export-name" value="${baseName()}" maxlength="128" autocomplete="off"></label>
   <div class="field-pair">
     <label>Events<select id="export-rows"><option value="all">Full query</option><option value="selected">Page · displayed fields</option><option value="page">Page · all fields</option></select></label>
     <label>Format<select id="export-type"><option value="ndjson">JSON Lines</option><option value="csv">CSV</option><option id="json-page" value="json">JSON array</option></select></label>
   </div>
   <div id="full-export"><p class="small">All rows returned by this query, including any pipeline limits. Requires a complete response from storage.</p>
   <pre>${esc(query.query)}</pre><p class="small">${esc(query.start || "Open start")} – ${esc(query.end || "Open end")}</p></div>
   <div id="page-export"><p class="small">Save ${count(app.rows.length)} rows currently loaded in this tab. The page can include untrusted log messages. Import CSV columns as text.</p>${partial ? '<p class="time-error">The displayed results may be incomplete.</p>' : ""}</div>
   ${picker ? '<label class="check-row"><input type="checkbox" id="export-disk">Stream directly to a file</label>' : ""}
   <p id="csv-note" class="small">CSV preserves raw fields. Import as text to avoid spreadsheet formula evaluation.</p>`,
    action("dismiss", "Cancel") + action("confirm-export", "Download", "download", "", "btn primary"),
  );
  const update = () => {
    const all = $("#export-rows").value === "all";
    $("#full-export").hidden = !all;
    $("#page-export").hidden = all;
    $("#json-page").disabled = all;
    if (all && $("#export-type").value === "json") $("#export-type").value = "ndjson";
    if (picker) $("#export-disk").parentElement.hidden = !all;
    $("#csv-note").hidden = $("#export-type").value !== "csv";
  };
  $("#export-rows", d).onchange = $("#export-type", d).onchange = update;
  update();
}
export function copyResults() {
  return copy(lines(app.view === "stats" ? app.statsRows || [] : pageRows(true)));
}

// Fetch does not expose HTTP trailers. Decode the negotiated payload
// independently of fetch's chunk boundaries and publish only on success.
export async function decodeChunks(res, emit, signal) {
  if (res.headers.get("X-Open-VLogs-Framing") !== "chunks-v1") {
    await res.body?.cancel();
    throw Error(
      "The server did not confirm export framing. Refresh this tab and verify the server version.",
    );
  }
  const reader = res.body.getReader();
  let header = 0,
    length = 0,
    remain = 0,
    end = false;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (signal.aborted) throw new DOMException("Download cancelled", "AbortError");
      if (done) break;
      for (let i = 0; i < value.length; ) {
        if (end) throw Error("Unexpected data after the export completed.");
        if (remain === 0) {
          length = length * 256 + value[i++];
          if (++header < 4) continue;
          if (length > 1048576) throw Error("Invalid export block. No file saved.");
          remain = length;
          end = length === 0;
          header = length = 0;
        } else {
          const n = Math.min(remain, value.length - i);
          await emit(value.subarray(i, i + n));
          remain -= n;
          i += n;
        }
      }
    }
    if (!end || res.headers.get("VL-Partial-Response") === "true")
      throw Error(
        "The query ended before all rows arrived. Check storage availability or narrow the time range.",
      );
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}
async function entireQuery(format, name, useDisk) {
  const params = {
    ...app.lastRun,
    format,
    stream_framing: 1,
    allow_partial_response: 0,
  };
  const ctrl = new AbortController();
  app.exporting?.abort();
  app.exporting = ctrl;
  let writer, dialog;
  const stop = () => {
    if (!dialog.open) ctrl.abort();
  };
  try {
    if (useDisk) {
      const file = await window.showSaveFilePicker({ suggestedName: name });
      writer = await file.createWritable();
    }
    if (ctrl.signal.aborted) throw new DOMException("Download cancelled", "AbortError");
    dialog = modal(
      "Exporting query",
      `<p>${esc(name)}</p><p class="small" id="export-progress" role="status">Waiting for storage…</p>`,
      action("dismiss", "Cancel download"),
    );
    dialog.addEventListener("close", stop);
    const parts = [];
    let bytes = 0;
    const res = await post("query", params, ctrl.signal);
    await decodeChunks(
      res,
      async (piece) => {
        if (ctrl.signal.aborted || !dialog.open)
          throw new DOMException("Download cancelled", "AbortError");
        if (writer) await writer.write(piece);
        else parts.push(piece);
        bytes += piece.byteLength;
        $("#export-progress").textContent = size(bytes) + " received · Checking for completion";
      },
      ctrl.signal,
    );
    if (ctrl.signal.aborted || !dialog.open) throw new DOMException("Download cancelled", "AbortError");
    if (writer) await writer.close();
    else download(new Blob(parts, { type: typeOf(format) }), name);
    dialog.close();
    toast("Export ready · " + size(bytes));
  } catch (e) {
    if (writer) await writer.abort().catch(() => {});
    if (!ctrl.signal.aborted && e.name !== "AbortError")
      modal(
        "Export stopped",
        `<p role="alert">${esc(e.message)}</p><p class="small">No completed export was saved.</p>`,
        action("dismiss", "Close"),
      );
  } finally {
    dialog?.removeEventListener("close", stop);
    if (app.exporting === ctrl) app.exporting = null;
  }
}
export async function exportRows(format, scope = "all", name = "", disk = false) {
  const filename = nameFor(name, format);
  if (app.view === "stats") return exportStats(format, filename);
  if (scope === "all") return entireQuery(format, filename, disk);
  if (!app.rows.length) return toast("No displayed events to export");
  const data = pageBlob(format, scope === "selected");
  $("#dialog").close();
  download(data, filename);
  toast($("#partial").hidden ? "Page export ready" : "Page exported · Results may be incomplete");
}
