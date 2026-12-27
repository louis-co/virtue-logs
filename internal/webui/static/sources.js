import {
  $,
  $$,
  app,
  action,
  count,
  endpoint,
  esc,
  icon,
  modal,
  pretty,
  root,
  size,
  tiny,
  toast,
} from "./ui.js";
export const sources = [
  [
    "JSON Lines",
    "braces",
    "Application logs, Fluent Bit, Vector",
    "/insert/jsonline?_msg_field=message&_stream_fields=service,host",
    "application/x-ndjson",
    `{"message":"Index ready","service":"catalog","host":"node-1","level":"info"}`,
  ],
  [
    "Elasticsearch bulk",
    "layers",
    "Filebeat, OpenSearch, Fluentd, Logstash",
    "/insert/elasticsearch/_bulk?_msg_field=message&_time_field=@timestamp&_stream_fields=service",
    "application/x-ndjson",
    `{"create":{"_index":"application"}}\n{"message":"Order accepted","service":"checkout","level":"info"}\n`,
  ],
  [
    "Grafana Loki",
    "chart-column",
    "Alloy, Promtail, Loki push clients",
    "/insert/loki/api/v1/push",
    "application/json",
    `{"streams":[{"stream":{"service":"worker"},"values":[["0","Job completed",{"level":"info"}]]}]}`,
  ],
  [
    "OpenTelemetry",
    "workflow",
    "OTLP logs over HTTP, protobuf and gRPC",
    "/insert/opentelemetry/v1/logs",
    "application/json",
    `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"Span completed"}}]}]}]}`,
  ],
  [
    "Datadog",
    "cloud",
    "Datadog Agent and Lambda extension",
    "/insert/datadog/api/v2/logs",
    "application/json",
    `[{"message":"Request completed","service":"edge","ddtags":"env:staging"}]`,
  ],
  [
    "Splunk HEC",
    "send",
    "Structured events, raw and batched HEC",
    "/insert/splunk/services/collector/event",
    "application/json",
    `{"host":"web-1","source":"nginx","event":"GET /health 200"}`,
  ],
  [
    "Journald",
    "square-terminal",
    "systemd journal export, including binary fields",
    "/insert/journald/upload",
    "application/vnd.fdo.journal",
    `_HOSTNAME=web-1\n_SYSTEMD_UNIT=nginx.service\nMESSAGE=Service restarted\nPRIORITY=6\n\n`,
  ],
  [
    "Syslog",
    "radio",
    "RFC 3164, RFC 5424, CEF and CEE",
    "-syslog.listenAddr.tcp=127.0.0.1:1514",
    null,
    "<14>1 - host app 22 - - service started",
  ],
  [
    "Native v1",
    "binary",
    "vlagent, ovagent and migration clients",
    "/insert/native?version=v1",
    "application/octet-stream",
    '{"_msg":"Shipment packed","service":"dispatch","region":"eu","level":"info"}',
  ],
];

export function sourcePage() {
  return `<div class="page-heading"><div><h1>Sources</h1><p>Choose a protocol to view its endpoint and try a sample payload.</p></div>${action("workspace", app.sample ? "Sample workspace" : "Tenant " + app.tenant, "database")}</div>
    <div class="source-grid">${sources.map(([name, ico, note, path], i) => `<button data-action="source" data-value="${i}" class="source-card card"><div class="inline"><span class="source-icon">${icon(ico, 20)}</span><span class="grow"></span>${icon("arrow-up-right", 17)}</div><h2>${name}</h2><p>${note}</p><code>${esc(path.split("?")[0])}</code></button>`).join("")}</div>
    <section class="card prose"><h2>Already collecting logs?</h2><p>Keep the existing sender and point it at a compatible path above. Use AccountID and ProjectID headers to select a tenant. Configure authentication before exposing a listener outside a trusted network.</p><p class="mono">${esc(root.href)}</p></section>`;
}

const kinds = [
  "jsonline",
  "elasticsearch",
  "loki",
  "opentelemetry",
  "datadog",
  "splunk",
  "journald",
  "syslog",
  "native",
];
const maxBytes = 256 * 1024;
const utf8 = new TextEncoder();
const shell = (s) => "'" + String(s).replaceAll("'", "'\\''") + "'";

// Construct an actual uncompressed native record. All string lengths are
// UTF-8 byte counts and the timestamp stays an integer throughout.
function nativeData(text, AccountID, ProjectID, at) {
  let fields;
  try {
    fields = JSON.parse(text);
  } catch {
    throw Error("Enter one valid JSON object for the native record.");
  }
  if (!fields || typeof fields !== "object" || Array.isArray(fields))
    throw Error("A native example needs one object.");
  const parts = [];
  const length = (n) => {
    const bytes = [];
    while (n >= 128) {
      bytes.push((n & 127) | 128);
      n >>>= 7;
    }
    bytes.push(n);
    return new Uint8Array(bytes);
  };
  const pairs = (data) => {
    const chunks = [length(data.length)];
    for (const pair of data)
      for (const value of pair) {
        const raw = utf8.encode(value);
        chunks.push(length(raw.length), raw);
      }
    return chunks;
  };
  const tenant = new DataView(new ArrayBuffer(8));
  tenant.setUint32(0, +AccountID);
  tenant.setUint32(4, +ProjectID);
  parts.push(new Uint8Array(tenant.buffer));
  const labels = [],
    event = [];
  for (const [k, v] of Object.entries(fields)) {
    if (k === "_time") continue;
    if (!k || k === "_stream" || k === "_stream_id" || (typeof v === "object" && v !== null))
      throw Error("Use a flat object with named fields. Service, region and host become stream labels.");
    if (v == null || v === "") continue;
    if (typeof v === "number" && Number.isInteger(v) && !Number.isSafeInteger(v))
      throw Error("Quote large integers to keep every digit.");
    if (["service", "region", "host"].includes(k)) labels.push([k, String(v)]);
    event.push([k === "_msg" ? "" : k, String(v)]);
  }
  if (!event.length) throw Error("Add a message or field to the native event.");
  const stream = pairs(labels);
  parts.push(length(stream.reduce((n, b) => n + b.length, 0)), ...stream);
  const timestamp = new DataView(new ArrayBuffer(8));
  let ns = BigInt(at) * 1000000n;
  if (fields._time != null) {
    if (typeof fields._time !== "string")
      throw Error("Use a UTC timestamp or a quoted nanosecond value.");
    const iso = fields._time.match(/^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z$/);
    if (iso && Number.isFinite(Date.parse(iso[1] + "Z")))
      ns = BigInt(Date.parse(iso[1] + "Z")) * 1000000n + BigInt((iso[2] || "").padEnd(9, "0"));
    else if (/^-?\d{1,19}$/.test(fields._time)) ns = BigInt(fields._time);
    else throw Error("Use a UTC timestamp or a quoted nanosecond value.");
    if (ns !== BigInt.asIntN(64, ns)) throw Error("Timestamp outside the native nanosecond range.");
  }
  timestamp.setBigInt64(0, ns);
  parts.push(new Uint8Array(timestamp.buffer), ...pairs(event));
  const packed = new Uint8Array(parts.reduce((n, b) => n + b.length, 0));
  let offset = 0;
  for (const b of parts) {
    packed.set(b, offset);
    offset += b.length;
  }
  return packed;
}
function commandFor({ kind, url, mime, body, headers }) {
  const { AccountID, ProjectID } = headers;
  if (kind === "syslog")
    return `open-vlogs -syslog.listenAddr.tcp=127.0.0.1:1514 -syslog.tenantID.tcp=${AccountID}:${ProjectID}\n\n# In another terminal\nprintf '%s\\n' ${shell(body)} | nc 127.0.0.1 1514`;
  const send = `curl -fsS ${shell(url.href)} \\\n  -H ${shell("Content-Type: " + mime)} \\\n  -H 'AccountID: ${AccountID}' -H 'ProjectID: ${ProjectID}' \\\n  --data-binary @-`;
  if (kind === "native") {
    let str = "";
    for (let i = 0; i < body.length; i += 8192) str += String.fromCharCode(...body.subarray(i, i + 8192));
    return `printf '%s' '${btoa(str)}' | python3 -c 'import sys,base64; sys.stdout.buffer.write(base64.b64decode(sys.stdin.read()))' | \\\n  ${send}`;
  }
  return `printf '%s' ${shell(body)} | \\\n  ${send}`;
}
function build(index) {
  const kind = kinds[index],
    [, , , path, mime] = sources[index];
  const text = $("#source-input").value;
  const at = +$("#source-input").dataset.at;
  const [AccountID, ProjectID] = app.tenant.split(":");
  const headers = { AccountID, ProjectID, "Content-Type": mime || "text/plain" };
  if (text.includes("\0")) throw Error("The text editor cannot send NUL bytes. Use a binary sender.");
  if (!text.trim()) throw Error("Enter a sample to continue.");
  if (text.length > maxBytes || utf8.encode(text).length > maxBytes)
    throw Error("Use a sample of 256 KiB or less.");
  const url = new URL(endpoint(mime ? path : "/"));
  url.username = url.password = "";
  for (const f of $$("[data-source-param]")) {
    const key = f.dataset.sourceParam;
    if (f.value.trim()) url.searchParams.set(key, f.value.trim());
    else url.searchParams.delete(key);
  }
  const body = kind === "native" ? nativeData(text, AccountID, ProjectID, at) : text;
  const bytes = typeof body === "string" ? utf8.encode(body).length : body.length;
  if (bytes > maxBytes) throw Error("The encoded body exceeds 256 KiB. Use a smaller sample.");
  return { kind, url, mime, body, headers, bytes };
}
function update(index) {
  const command = $("#source-command"),
    available = $("#source-size"),
    copy = $("[data-action=copy-command]");
  $("#source-result").replaceChildren();
  try {
    const spec = build(index);
    command.textContent = commandFor(spec);
    available.textContent = size(spec.bytes);
    copy.hidden = false;
    for (const b of $$(".source-action")) b.disabled = false;
  } catch (e) {
    available.textContent = "";
    command.textContent = e.message;
    copy.hidden = true;
    for (const b of $$(".source-action")) b.disabled = true;
  }
}
export function sourcePanel(index) {
  const [name, , note, path, mime, body] = sources[index];
  const kind = kinds[index],
    native = kind === "native",
    syslog = kind === "syslog";
  const params = new URL(endpoint(mime ? path : "/")).searchParams;
  const mapping = ["jsonline", "elasticsearch"].includes(kind)
    ? `<div class="source-mapping">${[
        ["_msg_field", "Message field", "_msg"],
        ["_time_field", "Timestamp field", "_time"],
        ["_stream_fields", "Stream fields", "service,host"],
        ["ignore_fields", "Ignore fields", "password,secret"],
      ]
        .map(
          ([key, label, hint]) =>
            `<label>${label}<input type="text" autocomplete="off" data-source-param="${key}" placeholder="${hint}" value="${esc(params.get(key))}"></label>`,
        )
        .join("")}</div>`
    : "";
  const input = native ? "Flat JSON object" : syslog ? "Syslog frame" : "Request body";
  const hint = native
    ? "The browser encodes a native v1 packet. Service, region and host are stream labels. An optional _time accepts UTC or quoted Unix nanoseconds."
    : syslog
      ? "Preview uses the default UTC stream parser. Use a TCP listener to send the event."
      : "Preview shows the receiver’s field mapping before any data is written.";
  const canPreview = app.workspace?.insert && app.workspace?.admin;
  const canSend = mime && app.workspace?.insert && !app.sample;
  const dialog = modal(
    name,
    `<p class="muted">${esc(note)}. ${hint}</p>
    <div class="source-entry">
      <div class="inline"><label for="source-input">${input}</label><small class="muted" id="source-size"></small><span class="grow"></span><button class="text-btn" id="load-source">${icon("file-text", 14)} Open file</button><input type="file" id="source-file" hidden></div>
      <textarea id="source-input" class="mono" rows="5" spellcheck="false" data-at="${Date.now()}">${esc(body)}</textarea>
    </div>${mapping}
    <details class="source-cli"><summary>Terminal command</summary><div class="code-wrap"><pre id="source-command"></pre>${tiny("copy-command", "Copy command", "copy")}</div></details>
    <p class="small">${app.sample ? "Sample workspace · Switch to a tenant to send events." : !app.workspace?.insert ? "The current account is read-only." : syslog ? "The example targets a loopback TCP listener." : "Send writes to tenant " + esc(app.tenant) + ". Files stay in this tab until you preview or send."}</p>
    <div id="source-result" aria-live="polite"></div>`,
    action("dismiss", "Close") +
      (canPreview ? action("preview-source", "Preview", "eye", index, "btn source-action") : "") +
      (canSend
        ? action("send-source", "Send event", "send", index, "btn primary source-action")
        : app.sample
          ? action("workspace", "Switch workspace", "database")
          : ""),
    "wide source-dialog",
  );
  const file = $("#source-file"),
    text = $("#source-input");
  $("#load-source").onclick = () => file.click();
  file.onchange = async () => {
    const entry = file.files[0];
    if (!entry) return;
    file.value = "";
    if (entry.size > maxBytes) return toast("Use a text file of 256 KiB or less");
    try {
      const data = new TextDecoder("utf-8", { fatal: true }).decode(await entry.arrayBuffer());
      if (!text.isConnected) return;
      text.value = data;
      update(index);
    } catch {
      toast("Choose a UTF-8 text file");
    }
  };
  for (const el of $$("textarea, [data-source-param]", dialog))
    el.addEventListener("input", () => update(index));
  update(index);
}
function renderPreview(info) {
  const result = `<strong>${count(info.parsed)} parsed · ${count(info.skipped)} skipped · No writes</strong>`;
  const w = info.time_window;
  const warning = !w
    ? "Storage-node retention is checked at write time."
    : w.expired || w.future
      ? `Outside local ingestion window · ${count(w.expired)} too old · ${count(w.future)} too far ahead`
      : "";
  const collision = info.collisions?.length
    ? `Overlapping fields include ${info.collisions.join(", ")}. The last value wins. ${info.consistent_prefix ? "" : "Enable -opentelemetry.consistentPrefix to separate attribute sources. "}Rename repeated attributes within a source.`
    : "";
  return `<div class="preview-title">${result}<span class="muted">Tenant ${esc(info.tenant)}</span></div>
    ${warning ? `<div class="source-warning">${esc(warning)}</div>` : ""}
    ${collision ? `<div class="source-warning">${esc(collision)}</div>` : ""}
    ${info.rows.map((r, i) => `<details class="sample-row" ${i === 0 ? "open" : ""}><summary><span class="truncate">${esc(r._msg)}</span><small>${Object.keys(r).length} fields</small></summary><pre>${pretty(r)}</pre></details>`).join("")}
    ${info.rows.length < info.parsed ? `<p class="small">Showing ${info.rows.length} of ${count(info.parsed)} events in this bounded preview.</p>` : ""}`;
}
export async function sendSource(index, preview = false) {
  const node = $("#source-result");
  if (
    !node ||
    !app.workspace?.insert ||
    (preview ? !app.workspace?.admin : app.sample || !sources[index][4])
  )
    return;
  const controls = $$(".source-action, #source-input, #load-source, [data-source-param]");
  const { kind, url, headers, body } = build(index);
  const target = preview ? endpoint("api/ingest/preview/" + kind + url.search) : url.href;
  for (const b of controls) b.disabled = true;
  node.textContent = preview ? "Parsing sample…" : "Sending…";
  try {
    const response = await fetch(target, { method: "POST", headers, body, redirect: "error" });
    if (!response.ok) {
      let message = await response.text();
      try {
        message = JSON.parse(message).error || message;
      } catch {}
      throw Error(message || "Receiver returned " + response.status);
    }
    if (preview) node.innerHTML = renderPreview(await response.json());
    else {
      const received = response.headers.get("X-Open-VLogs-Ingested") || 0,
        skipped = response.headers.get("X-Open-VLogs-Skipped") || 0;
      node.innerHTML = `<div class="inline"><strong>${count(received)} accepted · ${count(skipped)} skipped</strong><span class="grow"></span>${action("view-ingested", "View logs", "arrow-right", "", "text-btn")}</div>`;
    }
  } catch (e) {
    node.textContent = e.message;
  } finally {
    for (const b of controls) b.disabled = false;
    if (node.isConnected) node.scrollIntoView({ block: "nearest" });
  }
}
