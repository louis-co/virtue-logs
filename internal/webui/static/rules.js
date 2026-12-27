import {
  $,
  app,
  esc,
  icon,
  action,
  tiny,
  count,
  fmtTime,
  modal,
  fullQuery,
  scope,
  data,
  endpoint,
  download,
  toast,
} from "./ui.js";
import { stepLabel } from "./chart.js";

const badge = (state) =>
  `<span class="status-badge ${esc(state || "inactive")}">${esc(state || "inactive")}</span>`;
const labels = (values) =>
  Object.entries(values || {})
    .map(([k, v]) => `<span class="tag"><b>${esc(k)}</b> ${esc(v)}</span>`)
    .join(" ");
const stamp = (value) => (value ? fmtTime(value, "long") : "Awaiting evaluation");
function inspect(r, g) {
  const sampleRows = (r.samples || [])
    .map(
      (s) =>
        `<tr><td>${labels(s.labels)}</td><td class="mono">${esc(s.value)}</td><td>${esc(stamp(s.timestamp * 1000))}</td></tr>`,
    )
    .join("");
  const events = (r.alerts || [])
    .map(
      (
        a,
      ) => `<div class="alert-row"><div class="inline">${badge(a.state)} <strong>${esc(a.annotations?.summary || a.name)}</strong><span class="grow"></span><span class="mono">${esc(a.value)}</span></div>
    <div class="pills">${labels(a.labels)}</div>
    ${Object.entries(a.annotations || {})
      .filter(([k]) => k !== "summary")
      .map(([k, v]) => `<p><b>${esc(k)}</b> ${esc(v)}</p>`)
      .join("")}
    <p class="small">Active since ${esc(stamp(a.activeAt))}${a.endsAt ? " · Ended " + esc(stamp(a.endsAt)) : ""}</p></div>`,
    )
    .join("");
  const href = new URL("./", location.href);
  href.searchParams.set("tenant", g.tenant);
  href.searchParams.set("query", r.query);
  href.searchParams.set("range", "3600");
  href.hash = "explore";
  return `<details class="rule" ${r.lastError || r.state === "firing" ? "open" : ""}>
    <summary>${icon("chevron-right", 14)}<span class="rule-name">${esc(r.name)}</span>
    <span class="grow"></span>${badge(r.lastError ? "error" : r.type === "recording" ? "recording" : r.state)}</summary>
    <div class="rule-body">
      <div class="inline"><span class="small">Last evaluation · ${esc(stamp(r.lastEvaluation))}${r.lastEvaluation ? " · " + count(r.evaluationTime * 1000) + " ms" : ""}</span><span class="grow"></span>
      <a class="btn" href="${esc(href.href)}">${icon("arrow-up-right", 14)}Explore query</a></div>
      ${r.lastError ? `<p class="rule-failure">${esc(r.lastError)}</p>` : ""}
      <pre>${esc(r.query)}</pre>
      ${r.duration || r.keep_firing_for ? `<p>Pending for ${esc(stepLabel(r.duration))} · Keep firing for ${esc(stepLabel(r.keep_firing_for))}</p>` : ""}
      ${events}
      ${sampleRows ? `<div class="ops-scroll"><table class="ops-table"><thead><tr><th>Latest samples</th><th>Value</th><th>Time</th></tr></thead><tbody>${sampleRows}</tbody></table></div>` : '<p class="small">No active series at the last evaluation.</p>'}
    </div>
  </details>`;
}
async function status(reload = false) {
  const r = await fetch(endpoint("api/rules/" + (reload ? "reload" : "status")), {
    method: reload ? "POST" : "GET",
    cache: "no-store",
  });
  if (!r.ok) throw Error((await r.json().catch(() => ({}))).error || "Rule status unavailable");
  return (await r.json()).data;
}
export async function rulesPage() {
  const w = app.workspace;
  const header = `<div class="page-heading"><div><h1>Alerts</h1><p>Alerting and recording rules · Server configuration</p></div>
    <div class="inline">${w?.rules ? tiny("refresh-rules", "Refresh rules", "refresh-cw") : ""}${action("build-rule", "New rule", "plus", "", "btn primary")}</div></div>`;
  const proxy = w?.alertProxy
    ? `<a class="btn" href="${esc(endpoint("select/vmalert/"))}">Open vmalert ${icon("arrow-up-right", 14)}</a>`
    : "";
  if (!w?.rules) {
    return (
      header +
      `<section class="card prose starter-rule"><span class="source-icon">${icon("bell", 21)}</span><h2>Build a rule from your logs</h2>
      <p>Use a LogsQL expression to find matching events, test it against the selected workspace and download a rule file. Load the file at startup to evaluate it on a schedule.</p>
      <pre>open-vlogs -rule=alerts.yaml</pre>
      <p>${w?.admin ? "No local rule files are loaded." : "Only administrators can inspect server rules."} Notification delivery is optional. ${proxy}</p>
    </section>`
    );
  }
  try {
    const result = await status(),
      groups = result.groups || [];
    const rules = groups.flatMap((g) => g.rules || []),
      alerts = rules.flatMap((r) => r.alerts || []);
    const metrics = [
      ["Rules", rules.length, "layers"],
      ["Firing", alerts.filter((a) => a.state === "firing").length, "bell-ring"],
      ["Pending", alerts.filter((a) => a.state === "pending").length, "clock-3"],
      ["Evaluation errors", rules.filter((r) => r.lastError).length, "triangle-alert"],
    ];
    return (
      header +
      `<div class="metric-grid">${metrics.map(([k, v, ico]) => `<div class="card"><span>${icon(ico)} ${k}</span><strong>${count(v)}</strong></div>`).join("")}</div>
      <div class="inline rule-tools"><span class="small">Last reload · ${esc(stamp(result.lastReload))}</span><span class="grow"></span>${proxy}${action("reload-rules", "Reload files", "refresh-cw")}</div>
      ${result.lastReloadError ? `<p class="rule-failure">Last reload failed · ${esc(result.lastReloadError)}</p>` : ""}
      ${groups
        .map(
          (g) => `<section class="card rule-group"><div class="rule-heading"><h2>${esc(g.name)}</h2>
      <p>Tenant ${esc(g.tenant)} · Every ${esc(stepLabel(g.interval))} · Lookback ${esc(stepLabel(g.lookback))} · ${esc(g.file.split("/").at(-1))}</p></div>
      ${g.rules.map((r) => inspect(r, g)).join("")}</section>`,
        )
        .join("")}`
    );
  } catch (e) {
    return header + `<div class="rule-failure">${esc(e.message)}</div>`;
  }
}
function build() {
  const input = fullQuery().trim();
  const expression = /\|\s*(?:stats\b|count\()/.test(input)
    ? input
    : (input === "*" ? "level:=error" : input) +
      " | stats by (service) count() as events | filter events:>=3";
  const workspace = app.sample ? "Sample data · Synthetic events" : "Tenant " + scope();
  modal(
    "New rule",
    `<p class="muted">Test in ${esc(workspace)}. The preview makes a read-only query.</p>
    <div class="field-pair"><label>Rule name<input id="rule-name" value="ServiceErrorBurst" maxlength="128"></label>
    <label>Type<select id="rule-type"><option value="alert">Alert</option><option value="record">Recording</option></select></label></div>
    <label>LogsQL expression<textarea id="rule-query" rows="4" class="mono" spellcheck="false">${esc(expression)}</textarea></label>
    <p class="small">An alert fires for each series that remains in the result. Add a filter after stats to define the threshold.</p>
    <div class="field-pair">
      <label>Evaluate every<select id="rule-every"><option>1m</option><option>15s</option><option>5m</option><option>15m</option></select></label>
      <label id="rule-for-label">Pending for<select id="rule-for"><option>0s</option><option>1m</option><option>5m</option><option>15m</option></select></label>
    </div>
    <div id="rule-preview"></div>
    <p class="small">The file targets tenant ${esc(app.tenant)}. ${app.sample ? "Sample events will not be included. " : ""}Review the YAML and load it with <code>-rule=alerts.yaml</code>.</p>`,
    action("dismiss", "Cancel") +
      action("preview-rule", "Test rule", "play") +
      action("export-rule", "Download YAML", "download", "", "btn primary"),
    "wide",
  );
  $("#rule-type").onchange = () => {
    $("#rule-for-label").hidden = $("#rule-type").value === "record";
  };
}
function definition() {
  const name = $("#rule-name").value.trim(),
    type = $("#rule-type").value;
  const query = $("#rule-query").value.trim(),
    interval = $("#rule-every").value,
    hold = $("#rule-for").value;
  if (!/^[a-zA-Z_][a-zA-Z0-9_:]*$/.test(name))
    throw Error("Use a name starting with a letter or underscore.");
  if (!query) throw Error("Enter a LogsQL expression.");
  const [a, p] = app.tenant.split(":");
  const lines = [
    "groups:",
    "  - name: " + JSON.stringify(name + "-group"),
    "    type: vlogs",
    "    interval: " + interval,
    "    headers:",
    '      - "AccountID: ' + a + '"',
    '      - "ProjectID: ' + p + '"',
    "    rules:",
    "      - " + type + ": " + JSON.stringify(name),
    "        expr: " + JSON.stringify(query),
  ];
  if (type === "alert" && hold !== "0s") lines.push("        for: " + hold);
  return { query, interval, yaml: lines.join("\n") + "\n" };
}
export async function rulesAction(op, button, routePage) {
  if (op === "build-rule") {
    build();
    return;
  }
  if (op === "refresh-rules" || op === "reload-rules") {
    button.disabled = true;
    try {
      if (op === "reload-rules") {
        await status(true);
        toast("Rules reloaded");
      }
    } catch (e) {
      toast(e.message);
    } finally {
      button.disabled = false;
    }
    return routePage();
  }
  const node = $("#rule-preview");
  button.disabled = true;
  try {
    const { query, interval, yaml } = definition();
    if (op === "export-rule") {
      download(new Blob([yaml], { type: "application/yaml" }), "alerts.yaml");
      return;
    }
    node.textContent = "Evaluating…";
    const params = { query };
    if (!/_time\s*:/.test(query)) {
      params.start = "-" + interval;
      params.end = "now";
    }
    const result = (await data("stats_query", params)).data.result;
    if (!node.isConnected) return;
    node.innerHTML = `<strong>${count(result.length)} matching series</strong>${result
      .slice(0, 8)
      .map(
        (s) =>
          `<div class="inline"><div class="pills">${labels(s.metric)}</div><span class="grow"></span><strong>${esc(s.value[1])}</strong></div>`,
      )
      .join("")}${result.length > 8 ? "<p>Showing the first eight series.</p>" : ""}`;
  } catch (e) {
    if (node) node.textContent = e.message;
  } finally {
    button.disabled = false;
  }
}
