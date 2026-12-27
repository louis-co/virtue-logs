// Launch the exact delivery binary on a loopback-only dynamic port. Never
// fall back to a developer's existing server or write to their database.
import { after, before, test } from "node:test";
import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { chromium, webkit, firefox } from "playwright";

let browser, server, dir, base;
async function launch(dir, flags = []) {
  const binary = process.env.OV_BINARY || fileURLToPath(new URL("../../bin/open-vlogs", import.meta.url));
  const server = spawn(binary, ["-storageDataPath=" + dir, "-httpListenAddr=127.0.0.1:0", ...flags], {
    env: { PATH: process.env.PATH, HOME: dir, TMPDIR: dir, GOMAXPROCS: process.env.GOMAXPROCS },
    stdio: ["ignore", "ignore", "pipe"],
  });
  const base = await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      server.kill("SIGINT");
      reject(Error("server failed to listen"));
    }, 8000);
    let output = "";
    server.once("error", reject);
    server.once("exit", (code) => reject(Error("server exited " + code + " " + output)));
    server.stderr.on("data", (b) => {
      output += b;
      const match = output.match(/listening at (http:\/\/127\.0\.0\.1:\d+\/)/);
      if (match) {
        clearTimeout(timeout);
        resolve(match[1]);
      }
    });
  });
  return { base, server };
}
async function shutdown(server) {
  if (server?.pid && server.exitCode === null) {
    const done = once(server, "exit");
    server.kill("SIGINT");
    const [code] = await done;
    assert.equal(code, 0, "expected graceful shutdown");
  }
}
before(async () => {
  dir = await mkdtemp(join(tmpdir(), "open-vlogs-browser-"));
  ({ server, base } = await launch(dir));
  browser = await { chromium, webkit, firefox }[process.env.OV_BROWSER || "chromium"].launch({
    executablePath: process.env.OV_BROWSER_PATH,
    headless: true,
  });
});
after(async () => {
  await browser?.close();
  await shutdown(server);
  if (dir) await rm(dir, { recursive: true, force: true });
});

async function open(t, params = "", width = 1360, height = 850, origin = base) {
  const context = await browser.newContext({ viewport: { width, height }, colorScheme: "light" });
  const page = await context.newPage();
  page.setDefaultTimeout(6500);
  const errors = [];
  const urls = [];
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("request", (r) => {
    if (!r.url().startsWith(origin) && !r.url().startsWith("blob:")) urls.push(r.url());
  });
  t.after(async () => {
    if (!t.passed) {
      t.diagnostic(
        "last state " +
          JSON.stringify(
            await page.evaluate(() => ({
              notice: document.querySelector("#notice")?.textContent,
              rows: document.querySelector("#rows")?.textContent.slice(0, 200),
              other: document.querySelector("#other")?.innerText.slice(0, 700),
              dialog: document.querySelector("#dialog")?.textContent.slice(-180),
              drawer: document.querySelector("#detail-data")?.textContent.slice(0, 180),
            })),
          ),
      );
    }
    await context.close();
    assert.deepEqual(errors, []);
    assert.deepEqual(urls, [], "explorer must work without third party requests");
  });
  const el = (s) => page.locator(s).first();
  const click = async (action, value) =>
    el('[data-action="' + action + '"]' + (value != null ? '[data-value="' + value + '"]' : "")).click();
  const done = async () => el('#run[aria-label="Run query"]').waitFor();
  const query = async (q) => {
    await el("#query").fill(q);
    await el("#query").press("Control+Enter");
    await done();
  };
  await page.goto(origin + "select/vmui/" + params);
  await el("#connection.ok").waitFor({ state: "attached" });
  if (await el("#explorer").isVisible()) await done();
  return { page, el, click, done, query };
}

test("onboarding, actual ingestion payloads, tenant switching and storage", async (t) => {
  const { page, el, click, done } = await open(t);
  await page.getByText("Connect your first log source").waitFor();
  await click("sources");
  await el(".source-card").waitFor();
  assert.equal(await page.locator(".source-card").count(), 9);
  for (let i = 0; i < 9; i++) {
    await click("source", i);
    await click("preview-source");
    await el(".sample-row pre").waitFor();
    assert.match(
      await el("#source-result strong").textContent(),
      /1 parsed · 0 skipped · No writes/,
      "source " + i,
    );
    const status = await (await fetch(base + "api/workspace")).json();
    assert.equal(status.storage.Rows, Math.min(i, 7), "preview saved a row on source " + i);
    if (i === 7) {
      assert.equal(await page.locator("[data-action=send-source]").count(), 0);
      await click("dismiss");
      continue;
    }
    await click("send-source");
    await el("#source-result strong").waitFor();
    assert.match(await el("#source-result").textContent(), /1 accepted · 0 skipped/, "source " + i);
    await click(i === 8 ? "view-ingested" : "dismiss");
  }
  await el(".log-row").waitFor();
  await done();
  assert.equal(await page.locator(".log-row").count(), 8);
  assert.match(await el("#rows").textContent(), /Shipment packed/);
  assert.match(await el("#rows").textContent(), /Index ready/);
  await el('[data-nav="storage"]').click();
  await el(".metric-grid").waitFor();
  assert.equal(await el(".metric-grid strong").textContent(), "8");
  await click("flush");
  await click("snapshot");
  await page.getByText("Snapshot created", { exact: true }).waitFor();
  await click("dismiss");
  await el('[data-nav="explore"]').click();
  await el("#workspace").click();
  await el("#account-input").fill("81");
  await click("apply-tenant");
  await el("#rows .empty").waitFor();
  assert.match(await el("#workspace").textContent(), /81:0/);
  await el("#workspace").click();
  await click("tenant-choice", "0:0");
  await el(".log-row").waitFor();
});

test("chart, table, zoom and statistics share exact partial-minute bounds", async (t) => {
  const minute = Math.floor(Date.now() / 60_000) * 60_000 - 120_000;
  const start = minute + 2000;
  const end = minute + 30000;
  const response = await fetch(base + "insert/jsonline", {
    method: "POST",
    headers: { AccountID: "131" },
    body: [1, 2, 15, 30, 59]
      .map((i) => JSON.stringify({ _msg: "second " + i, _time: new Date(minute + i * 1000) }))
      .join("\n"),
  });
  assert.equal(response.ok, true);
  const { page, el, click, done } = await open(t, `?tenant=131:0&start=${start}&end=${end}&step=60`);
  assert.equal(await page.locator(".log-row").count(), 2);
  assert.equal(await el("#event-total").textContent(), "2 events");
  await el("#chart").hover();
  await el("#tooltip").waitFor();
  assert.match(await el(".tip-head").textContent(), /:02 – .*:30/);
  await el("#chart").click();
  await done();
  const params = new URL(page.url()).searchParams;
  assert.equal(+params.get("start"), start);
  assert.equal(+params.get("end"), end);
  assert.equal(await el("#event-total").textContent(), "2 events");
  await click("undo-zoom");
  await done();
  await click("view", "stats");
  await done();
  assert.equal(await el(".stats-table tbody tr td:last-child").textContent(), "2");
});

test("inspect the synthetic incident, zoom, filter, pivot and change tabs", async (t) => {
  const { page, el, click, done } = await open(t, "?sample=1");
  await el(".log-row").waitFor();
  assert.equal(await page.locator(".log-row").count(), 100);
  assert.equal(await page.locator("#legend button").count(), 4);
  const chart = await el("#chart").boundingBox();
  await page.mouse.move(chart.x + chart.width * 0.6, chart.y + 50);
  await el("#tooltip").waitFor();
  await page.mouse.down();
  await page.mouse.move(chart.x + chart.width * 0.78, chart.y + 32);
  await page.mouse.up();
  await el('[data-action="undo-zoom"]').waitFor();
  await done();
  await el('[title="Filter for error"]').click();
  await done();
  assert.ok((await page.locator(".level.error").count()) > 0);
  assert.equal(await page.locator(".level:not(.error)").count(), 0);
  await click("undo-zoom");
  await done();
  await click("next");
  await done();
  assert.match(await el("#pagination").textContent(), /101–200/);
  await click("prev");
  await done();
  await el(".log-row .message").click();
  await el(".detail-field").waitFor();
  await click("detail-tab", "json");
  await el("#drawer .json-key").waitFor();
  await click("detail-tab", "context");
  await el(".context-row.focus").waitFor();
  assert.ok((await page.locator(".context-row").count()) > 1);
  await page.keyboard.press("Escape");
  await click("unfilter");
  await done();
  await click("sidebar", "streams");
  await el(".stream-selector").click();
  await done();
  await el(".log-row").waitFor();
  await click("unfilter");
  await done();
  await click("view", "groups");
  await el("details.group-line").waitFor();
  await click("view", "json");
  await el(".json-list .json-key").waitFor();
  await click("view", "stats");
  await done();
  await el(".stats-plot circle").waitFor();
  await click("view", "logs");
  await done();
  await click("chart-menu");
  await click("chart-type", "line");
  await el("#chart polyline").waitFor();
  await click("chart-menu");
  await click("collapse-chart");
  assert.ok(await el("#chart").isHidden());
  await click("chart-menu");
  await click("collapse-chart");
  assert.ok(await el("#chart").isVisible());
});

test("execute all examples, persist saved queries, export data, errors and live tail", async (t) => {
  const beforeCount = (await (await fetch(base + "api/workspace")).json()).storage.Rows;
  const { page, el, click, done, query } = await open(t, "?sample=1");
  await click("syntax");
  const examples = await page.locator("#dialog [data-action=example]").count();
  await click("dismiss");
  assert.ok(examples >= 8);
  for (let i = 0; i < examples; i++) {
    await click("syntax");
    await page.locator("#dialog [data-action=example]").nth(i).click();
    await done();
    assert.equal(await el("#notice").textContent(), "", "example " + i);
    assert.ok((await page.locator(".log-row").count()) > 0, "example " + i);
  }
  await query("level:error");
  await click("save");
  await el("#saved-name").fill("Incident errors");
  await click("confirm-save");
  await el("[data-nav=saved]").click();
  await page.getByText("Incident errors").waitFor();
  await page.reload();
  await page.getByText("Incident errors").click();
  await el(".level.error").waitFor();
  await done();
  await click("history");
  await el("#dialog .example-list").waitFor();
  await click("dismiss");
  for (const format of ["ndjson", "csv"]) {
    await click("export");
    const download = page.waitForEvent("download");
    await click("download", format);
    const d = await download;
    assert.ok(d.suggestedFilename().endsWith("." + format));
    const file = await readFile(await d.path(), "utf8");
    const rows = file.trim().split("\n");
    assert.ok(rows.length > 100);
    if (format === "ndjson") for (const row of rows) assert.equal(JSON.parse(row).level, "error");
    else assert.ok(rows[0].includes("_msg"));
  }
  await query("* | stats bad_function()");
  await el("#notice").waitFor();
  await query("*");
  assert.equal(await el("#notice").textContent(), "");
  await el("#live").click();
  await page.waitForFunction(() => document.querySelector("#cost").textContent.includes("received"));
  const first = await el(".log-row .date").getAttribute("title");
  await page.waitForFunction((prev) => document.querySelector(".log-row .date")?.title !== prev, first);
  await el("#live").click();
  assert.equal(await el("#live").getAttribute("aria-pressed"), "false");
  const info = await (await fetch(base + "api/workspace")).json();
  assert.equal(info.storage.Rows, beforeCount, "sample mode cannot write into the real tenant");
});

test("mobile controls, keyboard navigation, theme and escaping", async (t) => {
  const { page, el, click, done, query } = await open(t, "?sample=1", 390, 844);
  await el(".log-row").waitFor();
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth === innerWidth));
  await click("theme");
  assert.equal(await el("html").getAttribute("data-theme"), "dark");
  await click("filters");
  await el('[title="Filter for warn"]').click();
  await done();
  await el(".level.warn").waitFor();
  await el(".log-row .message").click();
  await page.keyboard.press("ArrowDown");
  await el("#drawer").getByText("2 of 100").waitFor();
  await page.keyboard.press("Escape");
  assert.ok(await el("#drawer").isHidden());
  await click("unfilter");
  await done();
  const insert = await fetch(base + "insert/jsonline", {
    method: "POST",
    headers: { AccountID: "49" },
    body: JSON.stringify({ _msg: "<img src=x onerror=alert(1)>", service: "<script>throw 1</script>" }),
  });
  assert.ok(insert.ok);
  await el("#workspace").click();
  await el("#account-input").fill("49");
  await click("apply-tenant");
  await done();
  await el(".log-row").waitFor();
  assert.equal(await page.locator("#rows img").count(), 0);
  assert.ok((await el("#rows").textContent()).includes("<img"));
  await click("navigation");
  await click("go", "sources");
  await el(".source-card").waitFor();
  assert.ok(await page.evaluate(() => document.documentElement.scrollWidth === innerWidth));
});

test("cluster node status and a persistent partial-results warning", async (t) => {
  const extra = await launch(join(dir, "extra"));
  t.after(() => shutdown(extra.server));
  const hub = await launch(join(dir, "hub"), ["-storageNode=" + base + "," + extra.base]);
  t.after(() => shutdown(hub.server));
  const line = JSON.stringify({ _msg: "cluster check", service: "demo" });
  const reply = await fetch(hub.base + "insert/jsonline", {
    method: "POST",
    body: line + "\n" + line,
    headers: { AccountID: "41" },
  });
  assert.equal(reply.status, 200);
  const { el, page, click, query } = await open(t, "?tenant=41:0", 1280, 800, hub.base);
  assert.equal(await page.locator(".log-row").count(), 2);
  await el("[data-nav=storage]").click();
  await el(".ops-table").waitFor();
  assert.equal(await page.locator(".health.reachable").count(), 2);
  await shutdown(extra.server);
  await click("probe");
  await el(".health.unavailable").waitFor();
  await el("[data-nav=explore]").click();
  await el("#notice").waitFor();
  await query("options(allow_partial_response=true) *");
  await el("#partial").waitFor();
  assert.match(await el("#partial").textContent(), /partial/i);
  assert.equal(await page.locator(".log-row").count(), 1);
  await click("export");
  await click("download", "ndjson");
  await el("#dialog [role=alert]").waitFor();
  assert.match(await el("#dialog").textContent(), /strict query/);
  assert.ok(await el("#partial").isVisible());
});

test("preview and export a rule, run that file and observe a firing alert", async (t) => {
  const { el, click, page } = await open(t, "?sample=1");
  await el("[data-nav=alerts]").click();
  await click("build-rule");
  await el("#rule-query").fill(
    "_time:5m level:=error | stats by (service) count() as events | filter events:>=1",
  );
  assert.equal(await el("#rule-name").inputValue(), "ServiceErrorBurst");
  assert.equal(await page.evaluate(() => document.activeElement?.id), "rule-query");
  await click("preview-rule");
  await el("#rule-preview strong").waitFor();
  assert.match(await el("#rule-preview").textContent(), /[1-9]\d* matching series/);
  const e = page.waitForEvent("download");
  await click("export-rule");
  const download = await e;
  const source = await readFile(await download.path(), "utf8");
  assert.match(source, /alert: "ServiceErrorBurst"/);
  assert.match(source, /interval: 1m/);
  const file = join(dir, "exported.yaml");
  // Shorten the period for this isolated test, preserving the actual rule.
  await writeFile(file, source.replace("interval: 1m", "interval: 250ms"));
  const rules = await launch(join(dir, "local-rules"), ["-rule=" + file]);
  t.after(() => shutdown(rules.server));
  const r = await fetch(rules.base + "insert/jsonline", {
    method: "POST",
    body: JSON.stringify({ _msg: "test", service: "text<1>", level: "error" }),
  });
  assert.equal(r.status, 200);
  const admin = await open(t, "#alerts", 1280, 800, rules.base);
  await admin.el(".rule-name").waitFor();
  // Poll the actual rule state. A Promise returned to the browser's polling
  // predicate can otherwise be truthy before the scheduler has even ticked.
  const deadline = Date.now() + 6500;
  let state = "";
  while (Date.now() < deadline) {
    const response = await fetch(rules.base + "api/rules/status");
    const { data } = await response.json();
    state = data.groups[0].rules[0].state;
    if (state === "firing") break;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  assert.equal(state, "firing");
  await admin.click("refresh-rules");
  await admin.el(".rule .status-badge.firing").waitFor();
  assert.match(await admin.el(".alert-row").textContent(), /text<1>/);
  await admin.click("reload-rules");
  await admin.el(".rule .status-badge.firing").waitFor();
  await admin.el(".rule-body a").click();
  await admin.el(".log-row").waitFor();
  assert.ok((await admin.el("#rows").textContent()).includes("text<1>"));
});

test("mounted UI, assets, source commands and reads stay inside the proxy path", async (t) => {
  const mounted = await launch(join(dir, "mounted"), ["-http.pathPrefix=/tenant/logs/"]);
  const origin = mounted.base + "tenant/logs/";
  try {
    const redirect = await fetch(origin, { redirect: "manual" });
    assert.equal(redirect.headers.get("location"), "/tenant/logs/select/vmui/");
    assert.equal((await fetch(mounted.base + "health")).status, 404);
    const { page, el, click, done } = await open(t, "", 1260, 810, origin);
    await page.getByText("Connect your first log source").waitFor();
    await click("sources");
    await click("source", 0);
    assert.ok((await el("#source-command").textContent()).includes(origin + "insert/jsonline"));
    await click("send-source");
    await el("#source-result strong").waitFor();
    await click("view-ingested");
    await el(".log-row").waitFor();
    await done();
    assert.equal(await page.locator(".log-row").count(), 1);
    assert.ok(page.url().startsWith(origin));
  } finally {
    await shutdown(mounted.server);
  }
});

test("translate saved searches, review, edit and run only explicitly", async (t) => {
  const { page, el, click, done } = await open(t, "?sample=1", 390, 805);
  let executions = 0;
  page.on("request", (r) => {
    if (new URL(r.url()).pathname === "/select/logsql/query") executions++;
  });
  await click("syntax");
  await click("open-translator");
  const input = el("#translation-input"),
    preview = el("#translation-preview"),
    run = el("#translation-run");
  assert.ok(await preview.isDisabled());
  await el("#translation-example").click();
  await preview.click();
  await run.waitFor();
  assert.match(await el("#translation-query").innerText(), /GET/);
  assert.equal(executions, 0);
  await input.fill('{service="worker"} |= "<img src=fake>"');
  assert.ok(await run.isHidden());
  await preview.click();
  await run.waitFor();
  assert.equal(await page.locator("#dialog img").count(), 0);
  await el("#translation-language").selectOption("sql");
  assert.equal(await input.inputValue(), "");
  assert.ok(await run.isHidden());
  await input.fill("SELECT * FROM logs JOIN users");
  await preview.click();
  await el(".translation-error").waitFor();
  assert.ok(await run.isHidden());
  await el("#translation-example").click();
  await preview.click();
  await run.waitFor();
  const converted = await el("#translation-query").innerText();
  assert.match(converted, /stats by \(service\)/);
  assert.ok(await el("#dialog").evaluate((d) => d.scrollWidth <= d.clientWidth + 1));
  assert.equal(executions, 0);
  await run.click();
  await done();
  assert.equal(executions, 1);
  assert.equal(await el("#query").inputValue(), converted);
  await el(".log-row").waitFor();
  assert.equal(await el("#notice").textContent(), "");
});

test("complete fields, quoted values and pipelines without leaking other workspaces", async (t) => {
  const special = 'check "out" # | <svg>';
  const data = [
    { _msg: "order paid", level: "info", "route name": special, status: "200" },
    { _msg: "order declined", level: "error", "route name": "checkout", status: "503" },
    { _msg: "order timed out", level: "error", "route name": special, status: "504" },
  ];
  for (const [account, rows] of [
    ["128", data],
    ["129", [{ _msg: "private", level: "private", otherTenant: "unique" }]],
  ]) {
    const r = await fetch(base + "insert/jsonline", {
      method: "POST",
      headers: { AccountID: account },
      body: rows.map((x) => JSON.stringify(x)).join("\n"),
    });
    assert.ok(r.ok);
  }
  const { page, el, click, done, query } = await open(t, "?tenant=128:0");
  const input = el("#query");
  const choose = async (text) =>
    page.locator("#suggestions [role=option]").filter({ hasText: text }).first().click();
  await input.fill("lev");
  assert.equal(await input.getAttribute("aria-activedescendant"), "completion-0");
  await input.press("Tab");
  assert.equal(await input.inputValue(), "level:");
  await input.press("ArrowDown");
  assert.equal(await input.getAttribute("aria-activedescendant"), "completion-1");
  await input.press("Escape");
  assert.ok(await el("#suggestions").isHidden());
  assert.equal(await page.evaluate(() => document.activeElement.id), "query");
  await input.press("Control+Space");
  assert.equal(await page.locator("#suggestions").getByText("private").count(), 0);
  await choose("error");
  assert.equal(await input.inputValue(), 'level:="error"');
  await input.press("Enter");
  await done();
  assert.equal(await page.locator(".log-row").count(), 2);
  await input.fill("rou");
  await input.press("Tab");
  assert.equal(await input.inputValue(), '"route name":');
  assert.equal(await page.locator("#suggestions span svg").count(), 0);
  await choose(special);
  assert.equal(await input.inputValue(), '"route name":=' + JSON.stringify(special));
  assert.equal(await el("#query-colors").textContent(), await input.inputValue());
  assert.equal(await page.locator("#query-colors svg").count(), 0);
  await input.press("Control+Enter");
  await done();
  assert.equal(await page.locator(".log-row").count(), 2);
  await input.fill("*|sta");
  await input.press("Tab");
  assert.equal(await input.inputValue(), "*|stats count() as events");
  await input.press("Control+Enter");
  await done();
  assert.equal(await page.locator(".log-row").count(), 1);
  await input.fill("* | fields sta");
  await input.press("Tab");
  assert.equal(await input.inputValue(), "* | fields status");
  await input.fill("* # skip | stats count()");
  assert.ok(await el("#suggestions").isHidden());
  await input.fill('status:in(* | fields status) |filter _msg:~"order|paid" # | inner\n|limit 2');
  await click("format-query");
  const formatted = 'status:in(* | fields status)\n| filter _msg:~"order|paid" # | inner\n| limit 2';
  assert.equal(await input.inputValue(), formatted);
  await input.selectText();
  await input.press("Control+/");
  assert.ok((await input.inputValue()).split("\n").every((x) => x.startsWith("# ")));
  await input.press("Control+/");
  assert.equal(await input.inputValue(), formatted);
  await query("options(global_filter=(level:info OR level:error)) * # unmatched | stats bad()");
  await el('[title="Filter for error"]').click();
  await done();
  assert.equal(await el("#notice").textContent(), "");
  assert.equal(await page.locator(".log-row").count(), 2);
  await click("view", "stats");
  await done();
  assert.equal(await el(".stats-table tbody tr td:last-child").textContent(), "2");
  await el("#workspace").click();
  await el("#account-input").fill("129");
  await click("apply-tenant");
  await done();
  await input.fill("level:");
  await el("#suggestions").getByText("private").waitFor();
  assert.ok(!(await el("#suggestions").textContent()).includes("error"));
});

test("compare signed sparse series and export the exact samples on screen", async (t) => {
  const a = Math.floor(Date.now() / 60000) * 60000 - 6 * 60000;
  const rows = [
    [0, "east", -2.5],
    [1, "east", 0],
    [2, "east", 1.5],
    [4, "east", -1],
    [0, "west,<tag>", -4.25],
    [2, "west,<tag>", "missing"],
    [4, "west,<tag>", 2],
  ];
  const res = await fetch(base + "insert/jsonline", {
    method: "POST",
    headers: { AccountID: "130" },
    body: rows
      .map(([minute, region, delta]) =>
        JSON.stringify({
          _time: new Date(a + minute * 60000 + 1000),
          _msg: "measurement",
          region,
          delta,
        }),
      )
      .join("\n"),
  });
  assert.ok(res.ok);
  const params = new URLSearchParams({
    tenant: "130:0",
    query: "* | stats by (region) avg(delta) as net",
    view: "stats",
    step: 60,
    start: a,
    end: a + 300000,
  });
  const { page, el, click, done } = await open(t, "?" + params);
  const plot = el(".stats-plot");
  assert.equal(await el(".stat-count").textContent(), "2 of 2 plotted");
  assert.equal(await page.locator(".stats-plot circle").count(), 6);
  assert.equal(await page.locator(".stats-plot tag").count(), 0);
  const lineInfo = await plot.evaluate((node) => {
    const points = Array.from(node.querySelectorAll("circle"), (c) => +c.getAttribute("cy"));
    return { points, zero: +node.querySelector(".zero").getAttribute("y1"), height: node.clientHeight };
  });
  assert.ok(lineInfo.points.every((p) => p > 0 && p < lineInfo.height - 21));
  assert.ok(Math.max(...lineInfo.points) > lineInfo.zero && Math.min(...lineInfo.points) < lineInfo.zero);
  const east = page.locator(".stat-name").filter({ hasText: "east" });
  await east.click();
  assert.equal(await el(".stat-count").textContent(), "1 of 2 plotted");
  const path = await el(".stat-line").getAttribute("d");
  assert.equal(path.match(/M/g).length, 2, "empty intervals must break the curve");
  const xs = await page
    .locator(".stats-plot circle")
    .evaluateAll((nodes) => nodes.map((n) => +n.getAttribute("cx")));
  assert.ok(Math.abs((xs[3] - xs[2]) / (xs[1] - xs[0]) - 2) < 0.01);
  await plot.press("ArrowRight");
  assert.equal(await el("#tooltip strong").textContent(), "-2.5");
  await plot.press("ArrowRight");
  assert.equal(await el("#tooltip strong").textContent(), "0");
  await plot.press("ArrowRight");
  await plot.press("ArrowRight");
  assert.equal(await el("#tooltip strong").textContent(), "—");
  await plot.press("ArrowRight");
  await plot.press("Enter");
  await done();
  assert.equal(+new URL(page.url()).searchParams.get("start"), a + 240000);
  await click("undo-zoom");
  await done();
  await click("stat-reset");
  await click("stat-sort", "min");
  await click("stat-sort", "min");
  assert.match(await el(".stat-name").textContent(), /west/);
  await el("#find-series").fill("west");
  assert.equal(await page.locator(".stats-table tbody tr").count(), 1);
  await el(".stat-toggle").click();
  assert.equal(await el(".stat-count").textContent(), "1 of 2 plotted");
  for (const format of ["ndjson", "csv"]) {
    await click("export");
    const pending = page.waitForEvent("download");
    await click("download", format);
    const file = await readFile(await (await pending).path(), "utf8");
    const lines = file.trim().split(/\r?\n/);
    if (format === "csv") {
      assert.equal(lines.length, 8);
      assert.equal(lines[0], "_time,metric,labels,value");
      assert.ok(file.includes('{""region"":""west,<tag>""}'));
    } else {
      const samples = lines.map((line) => JSON.parse(line));
      assert.equal(samples.length, 7);
      assert.ok(samples.every((s) => s.metric === "net"));
      assert.ok(
        samples.some(
          (s) =>
            s.labels.region === "east" && s._time === new Date(a).toISOString() && s.value === "-2.5",
        ),
      );
      assert.ok(samples.some((s) => s.value === "NaN"));
    }
  }
  await page.setViewportSize({ width: 375, height: 812 });
  await page.waitForFunction(() => document.querySelector(".stats-plot svg").width.baseVal.value < 375);
  assert.ok(
    await page.evaluate(
      () =>
        document.documentElement.scrollWidth === innerWidth && !document.querySelector(".stat-name tag"),
    ),
  );
});

test("preview a UTF-8 file, adjust mapping, check retention and keep samples isolated", async (t) => {
  const { page, el, click } = await open(t, "?tenant=133:4", 390, 844);
  await click("sources");
  await click("source", 0);
  const now = Date.now(),
    rows = [-100, 0, 100]
      .map((day) =>
        JSON.stringify({
          host: "controller",
          at: new Date(now + day * 86400000),
          event: "l'été <img> 🛰️",
          remove: "hidden",
        }),
      )
      .join("\n");
  await el("#source-file").setInputFiles({
    name: "three.ndjson",
    mimeType: "application/x-ndjson",
    buffer: Buffer.from(rows),
  });
  await page.waitForFunction(() => document.querySelector("#source-input").value.includes("controller"));
  for (const [key, value] of Object.entries({
    _msg_field: "event",
    _time_field: "at",
    _stream_fields: "host",
    ignore_fields: "remove",
  }))
    await el('[data-source-param="' + key + '"]').fill(value);
  await click("preview-source");
  await el(".sample-row").waitFor();
  assert.equal(await page.locator(".sample-row").count(), 3);
  assert.equal(await page.locator(".sample-row img").count(), 0);
  const row = JSON.parse(await el(".sample-row pre").textContent());
  assert.equal(row._stream, '{host="controller"}');
  assert.equal(row._msg, "l'été <img> 🛰️");
  assert.ok(!Object.hasOwn(row, "remove"));
  assert.match(await el(".source-warning").textContent(), /1 too old · 1 too far ahead/);
  assert.ok((await el("#source-command").textContent()).includes("l'\\''été"));
  assert.equal(
    (
      await (
        await fetch(base + "select/logsql/query?query=*", {
          headers: { AccountID: "133", ProjectID: "4" },
        })
      ).text()
    ).trim(),
    "",
  );
  await click("dismiss");
  await click("source", 8);
  const stamp = new Date(now).toISOString().replace("Z", "456789Z");
  await el("#source-input").fill(
    JSON.stringify({ _time: stamp, _msg: "à".repeat(130), service: "café", region: "東京" }),
  );
  await click("preview-source");
  await el(".sample-row").waitFor();
  const event = JSON.parse(await el(".sample-row pre").textContent());
  assert.equal(event._time, stamp);
  assert.equal(event._msg, "à".repeat(130));
  assert.equal(event._stream, '{region="東京",service="café"}');
  await el("#source-input").fill("oops");
  assert.ok(await el("[data-action=send-source]").isDisabled());
  assert.equal(await page.locator(".sample-row").count(), 0);
  await click("dismiss");
  const sample = await open(t, "?sample=1");
  await sample.el("[data-nav=sources]").click();
  await sample.click("source", 0);
  await sample.click("preview-source");
  await sample.el(".sample-row").waitFor();
  assert.equal(await sample.page.locator("[data-action=send-source]").count(), 0);
});

test("OTLP preview explains field overwrites without interpreting keys as markup", async (t) => {
  const { page, el, click } = await open(t, "?tenant=789:1");
  await click("sources");
  await click("source", 3);
  const key = "stage<img>";
  const attr = (value) => ({ key, value: { stringValue: value } });
  const data = {
    resourceLogs: [
      {
        resource: { attributes: [attr("early")] },
        scopeLogs: [{ logRecords: [{ body: { stringValue: "check" }, attributes: [attr("later")] }] }],
      },
    ],
  };
  await el("#source-input").fill(JSON.stringify(data));
  await click("preview-source");
  await el(".source-warning").waitFor();
  const warning = await el(".source-warning").textContent();
  assert.match(warning, /stage<img>/);
  assert.match(warning, /last value wins/);
  assert.match(warning, /consistentPrefix/);
  assert.equal(await page.locator("#source-result img").count(), 0);
  assert.match(await el(".sample-row pre").textContent(), /later/);
});

test("overview compares whole intervals, ranks streams and pivots into the precise matching rows", async (t) => {
  const end = Date.now() - 1000,
    start = end - 60000;
  const rows = Array.from({ length: 126 }, (_, i) => ({
    _time: new Date(i < 120 ? start + i : start - 1),
    service: i === 118 ? "<b>quiet</b>" : i === 119 ? "huge" : "busy",
    level: i === 119 ? "FATAL" : i < 12 ? "error" : "info",
    _msg: i === 119 ? "大".repeat(24000) : "Task " + i + " returned <img onerror=alert(1)>",
  }));
  const response = await fetch(base + "insert/jsonline?_stream_fields=service", {
    method: "POST",
    headers: { AccountID: "332" },
    body: rows.map((x) => JSON.stringify(x)).join("\n"),
  });
  assert.equal(response.ok, true);
  const { page, el, click, done, query } = await open(
    t,
    `?tenant=332:0&start=${start}&end=${end}&view=overview&query=*&group=service`,
  );
  const metrics = () => page.locator(".overview-metrics strong").allTextContents();
  assert.deepEqual((await metrics()).slice(0, 3), ["120", "3", "13"]);
  assert.match(await el(".overview-metrics").textContent(), /1,900% vs 6 prior/);
  assert.match(await el(".overview-metrics").textContent(), /2 with 1–2 events/);
  assert.equal(await page.locator(".overview [role=alert]").count(), 0);
  assert.equal(await page.locator(".overview img, .overview span b").count(), 0);
  assert.equal(await page.locator("[data-card=rare] .overview-bar").count(), 2);
  assert.match(await el("[data-card=top] .overview-bar").textContent(), /busy.*118/);
  assert.match(await el("[data-card=distinct] .overview-bar").textContent(), /busy.*118/);
  assert.match(await el("[data-card=patterns] .overview-bar").textContent(), /Task <N>.*119/);
  assert.equal(await el("[data-card=summary] .overview-bar:last-of-type b").textContent(), "1");
  await click("export");
  const promise = page.waitForEvent("download");
  await click("save-overview");
  const report = JSON.parse(await readFile(await (await promise).path(), "utf8"));
  assert.equal(report.results.summary[0].events, "120");
  assert.equal(report.bounds.start, new Date(start).toISOString());
  assert.equal(report.previous.end, report.bounds.start);
  await el("[data-card=rare] .overview-bar").click();
  await done();
  assert.equal(await page.locator(".log-row").count(), 1);
  assert.match(await el("#query").inputValue(), /_stream_id:/);
  await query("* | limit 1");
  await click("view", "overview");
  await done();
  assert.match(await el(".overview-warning").textContent(), /before the first pipe/);
  assert.equal((await metrics())[0], "120");
  await el("[data-card=summary] .overview-bar:last-of-type").click();
  await done();
  assert.equal(await page.locator(".log-row").count(), 1);
  assert.match(await el(".log-row").textContent(), /大/);
  await query("service:=absent");
  await click("view", "overview");
  await done();
  assert.deepEqual((await metrics()).slice(0, 3), ["0", "0", "0"]);
  assert.equal(await page.locator(".overview [role=alert]").count(), 0);
  await query("service:=busy");
  await el("[data-card=patterns] .overview-bar").click();
  await done();
  assert.equal(await page.locator(".log-row").count(), 100);
  assert.match(await el(".log-row").textContent(), /Task \d+ returned/);
  assert.equal(await page.locator("#rows img").count(), 0);
});

test("stream label choices preserve Loki shadowing, quote unusual values, and distinguish exact streams", async (t) => {
  const service = 'api, "blue" <img> \\z';
  const send = async (stream, msg, metadata = {}) => {
    const r = await fetch(base + "insert/loki/api/v1/push", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Scope-OrgID": "353:4" },
      body: JSON.stringify({ streams: [{ stream, values: [["0", msg, metadata]] }] }),
    });
    assert.equal(r.status, 204, await r.text());
  };
  await send({ service }, "shadow", { service: "different" });
  await send({ service, zone: "east" }, "superset");
  await send({ service: "billing" }, "bill");
  await send({ zone: "west" }, "no service");
  await send({}, "unlabelled");
  const { page, click, el, done } = await open(t, "?tenant=353:4");
  const rows = () => page.locator(".log-row").count();
  assert.equal(await rows(), 5);
  await page
    .locator(".message")
    .filter({ hasText: /^shadow$/ })
    .click();
  const label = page.locator(".detail-field.stream-field").filter({ hasText: "service" }).first();
  assert.match(await label.textContent(), /api, "blue"/);
  assert.match(
    await page
      .locator(".detail-field:not(.stream-field)")
      .filter({ hasText: "different" })
      .first()
      .textContent(),
    /different/,
  );
  await label.locator("[data-action=include]").click();
  await done();
  assert.equal(await rows(), 2);
  assert.equal(await page.locator(".pill.stream-tag").count(), 1);
  assert.equal(
    new URL(page.url()).searchParams.get("query"),
    '{"service"=' + JSON.stringify(service) + "}",
  );
  await click("sidebar", "labels");
  await click("label-toggle", "service");
  await el('[title="Include billing"]').click();
  await done();
  assert.equal(await rows(), 3);
  assert.match(new URL(page.url()).searchParams.get("query"), / OR /);
  await el('[title="Remove billing"]').click();
  await done();
  assert.equal(await rows(), 2);
  await el('[title="Include Any value"]').click();
  await done();
  assert.equal(await rows(), 3);
  assert.equal(new URL(page.url()).searchParams.get("query"), '{"service"!=""}');
  await el(".label-search").fill("bill");
  await page.locator(".label-value").filter({ hasText: "billing" }).hover();
  await el('[title="Exclude billing"]').click();
  await done();
  assert.equal(await rows(), 4);
  assert.match(new URL(page.url()).searchParams.get("query"), /^NOT /);
  await click("unfilter");
  await done();
  await el(".label-search").fill("");
  await click("label-sort", "name");
  await el(".label-search").fill("bl");
  await el(".label-search").pressSequentially("ue");
  assert.equal(await el(".label-search").inputValue(), "blue");
  assert.equal(await page.locator(".label-value").count(), 2);
  assert.equal(await page.locator("#facet-list img,#pills img").count(), 0);
  await click("sidebar", "streams");
  await el("#find-field").fill("blue");
  await el(".stream-selector").waitFor();
  assert.equal(await page.locator(".stream-selector").count(), 2);
  await page.locator(".stream-selector").filter({ hasNotText: "zone" }).click();
  await done();
  assert.equal(await rows(), 1);
  assert.equal(await el(".message").textContent(), "shadow");
  await click("unfilter");
  await done();
  await el("#find-field").fill("{}");
  await el(".stream-selector").click();
  await done();
  assert.equal(await rows(), 1);
  assert.equal(await el(".message").textContent(), "unlabelled");
  await click("unfilter");
  await done();
  await page.locator(".log-row").filter({ hasText: "superset" }).locator(".expand").click();
  await el(".inline-fields .stream-tag").waitFor();
  assert.equal(await page.locator(".inline-fields .stream-tag").count(), 2);
  await page.locator(".log-row").filter({ hasText: "superset" }).locator(".message").click();
  await click("detail-tab", "context");
  await el(".context-labels .tag").waitFor();
  assert.equal(await page.locator(".context-labels .tag").count(), 2);
  await page.getByText("Same stream", { exact: true }).click();
  await done();
  assert.equal(await rows(), 1);
  assert.equal(await el(".message").textContent(), "superset");
  assert.match(new URL(page.url()).searchParams.get("query"), /^_stream_id:"[0-9a-f]{48}"$/);
});

test("stream label search reaches beyond the first thousand and resets on workspace change", async (t) => {
  const response = await fetch(base + "insert/jsonline?_stream_fields=app", {
    method: "POST",
    headers: { AccountID: "354" },
    body: Array.from({ length: 1040 }, (_, i) =>
      JSON.stringify({ app: "app-" + i, _msg: "Message " + i }),
    ).join("\n"),
  });
  assert.equal(response.ok, true);
  const { page, click, el, done } = await open(t, "?tenant=354:0");
  await click("sidebar", "labels");
  await click("label-toggle", "app");
  await page.getByText(/1,000 of 1,040/).waitFor();
  assert.equal(await page.locator(".label-value").count(), 31);
  await click("label-more");
  assert.equal(await page.locator(".label-value").count(), 61);
  await el(".label-search").fill("APP-1039");
  await page.locator('[title="Include app-1039"] .facet-count').filter({ hasText: /^1$/ }).waitFor();
  await el('[title="Include app-1039"]').click();
  await done();
  assert.equal(await el(".message").textContent(), "Message 1039");
  await click("workspace");
  await el("#account-input").fill("355");
  await click("apply-tenant");
  await done();
  assert.equal(await page.locator(".log-row,.pill,.label-value").count(), 0);
  assert.doesNotMatch(await el("#facet-list").textContent(), /app-1039/);
});

test("zone-aware picker rejects DST gaps, disambiguates repeated times, and shares fixed instants", async (t) => {
  const { page, el, click, done } = await open(t, "?sample=1&tz=UTC");
  await click("zone");
  await el("#zone-name").fill("Mars/Local");
  await click("apply-zone");
  assert.ok(await el("#dialog").isVisible());
  await el("#zone-name").fill("America/New_York");
  await click("apply-zone");
  await done();
  assert.equal(new URL(page.url()).searchParams.get("tz"), "America/New_York");
  await click("time");
  await click("custom-time");
  const set = async (key, value) =>
    el("#custom-" + key).evaluate((node, v) => {
      node.value = v;
      node.dispatchEvent(new Event("input", { bubbles: true }));
    }, value);
  await set("start", "2026-03-08T02:20");
  await set("end", "2026-03-08T04:40");
  await click("apply-time");
  assert.ok(await el("#dialog").isVisible());
  assert.match(await el("#start-hint").textContent(), /does not exist/);
  await set("start", "2026-11-01T01:20");
  await set("end", "2026-11-01T01:30");
  assert.equal(await page.locator("#start-choice option").count(), 2);
  await el("#end-choice").selectOption({ index: 1 });
  await click("apply-time");
  await done();
  const a = Date.parse("2026-11-01T05:20:00Z"),
    z = Date.parse("2026-11-01T06:30:00Z");
  let p = new URL(page.url()).searchParams;
  assert.equal(+p.get("start"), a);
  assert.equal(+p.get("end"), z);
  assert.equal(await el("#zone-button").textContent(), "UTC−04:00 → UTC−05:00");
  await page.reload();
  await done();
  await click("time");
  await click("custom-time");
  assert.equal(+(await el("#end-choice").inputValue()), z);
  await click("apply-time");
  await done();
  await click("zone");
  await el("#zone-name").fill("Asia/Kathmandu");
  await click("apply-zone");
  await done();
  assert.equal(await el("#zone-button").textContent(), "UTC+05:45");
  assert.match(await el("#time-button").textContent(), /11:05.*12:15/);
  p = new URL(page.url()).searchParams;
  assert.equal(+p.get("start"), a);
  assert.equal(+p.get("end"), z);
  await page.setViewportSize({ width: 320, height: 568 });
  await page.waitForFunction(() => document.body.scrollWidth === innerWidth);
});

test("query range pins nanoseconds across hits, rows, statistics and export without double-shifting offsets", async (t) => {
  const baseSecond = new Date(Math.floor(Date.now() / 1000) * 1000 - 7200000);
  const prefix = baseSecond.toISOString().slice(0, 19);
  const stamp = (i) => prefix + ".12345678" + i + "Z";
  const res = await fetch(base + "insert/jsonline", {
    method: "POST",
    headers: { AccountID: "356" },
    body: [1, 2, 3].map((i) => JSON.stringify({ _time: stamp(i), _msg: "nano " + i })).join("\n"),
  });
  assert.equal(res.ok, true);
  const { page, el, click, done, query } = await open(t, "?tenant=356:0&tz=Asia/Kathmandu");
  assert.equal(await page.locator(".log-row").count(), 0);
  const requests = [];
  page.on("request", (req) => {
    if (req.url().includes("/select/logsql/"))
      requests.push([new URL(req.url()).pathname.split("/").at(-1), new URLSearchParams(req.postData())]);
  });
  await query("_time:[" + stamp(2) + "," + stamp(3) + ")");
  assert.equal(await el(".message").textContent(), "nano 2");
  assert.equal(await el("#event-total").textContent(), "1 event");
  assert.ok((await el("#time-button").getAttribute("title")).includes(stamp(3)));
  await click("export");
  const download = page.waitForEvent("download");
  await click("download", "ndjson");
  assert.equal(JSON.parse(await readFile(await (await download).path(), "utf8"))._time, stamp(2));
  await click("view", "stats");
  await done();
  assert.equal(await el(".stats-table tbody tr td:last-child").textContent(), "1");
  const reads = requests.filter(([path]) => ["hits", "query", "stats_query_range"].includes(path));
  assert.ok(reads.length >= 5);
  assert.equal(requests.filter(([path]) => path === "query_time_range").length, 1);
  assert.equal(new Set(reads.map(([, q]) => q.get("time"))).size, 1);
  for (const [path, q] of reads) {
    assert.equal(q.get("start"), stamp(2));
    assert.equal(q.get("end"), stamp(3));
    if (path !== "query") assert.equal(q.get("offset"), "20700s");
  }
  await click("view", "logs");
  await done();
  await query("_time:1h offset 90m");
  assert.equal(await page.locator(".log-row").count(), 3);
  assert.equal(await el("#event-total").textContent(), "3 events");
  await click("zone");
  await el("#follow-time").uncheck();
  await click("apply-zone");
  await done();
  assert.equal(await page.locator(".log-row").count(), 0);
  assert.equal(new URL(page.url()).searchParams.get("syncTime"), "0");
  await query("nothing");
  assert.match(await el("#time-button").textContent(), /Last 1 hour/);
});

test("independent chart and event grouping retain display choices, collapsed groups and recent fields", async (t) => {
  const { page, click, el, done } = await open(t, "?sample=1");
  await click("group");
  await el("#pick-group").fill("reg");
  await click("set-group", "region");
  await done();
  await click("chart-menu");
  await click("top");
  await el("#series-limit").fill("0");
  await click("apply-top");
  assert.ok(await el("#dialog").isVisible());
  await el("#series-limit").fill("2");
  await click("apply-top");
  await done();
  assert.equal(await page.locator("#legend button").count(), 3);
  assert.match(await el("#legend").textContent(), /Other \(remaining\)/);
  await click("chart-menu");
  await click("stacked");
  await click("view", "groups");
  await click("row-group");
  await click("set-row-group", "service");
  await el(".group-event").waitFor();
  assert.equal(await el(".group-head strong").textContent(), "service");
  assert.match(await el("#group").textContent(), /region/);
  await click("columns");
  await el("#group-order").selectOption("asc");
  await el("#find-column").fill("region");
  await click("select-columns", "1");
  await click("apply-columns");
  await el(".group-text .group-key").waitFor();
  assert.equal(await el(".group-key").textContent(), "region=");
  assert.ok(!(await el(".group-text").textContent()).includes("_msg="));
  const before = await el(".group-head span").textContent();
  await el(".group-head").click();
  await page.locator(".group-head").nth(1).click();
  await page.waitForFunction(() => document.querySelectorAll(".group-line")[1].open);
  const state = () =>
    page.locator(".group-line").evaluateAll((nodes) => nodes.slice(0, 2).map((e) => e.open));
  assert.deepEqual(await state(), [false, true]);
  await click("refresh");
  await done();
  assert.deepEqual(await state(), [false, true]);
  await page.reload();
  await done();
  assert.deepEqual(await state(), [false, true]);
  assert.equal(await el(".group-head span").textContent(), before);
  assert.equal(await el(".group-key").textContent(), "region=");
  assert.equal(new URL(page.url()).searchParams.get("stacked"), "0");
  await click("group");
  assert.equal(await el("#group-choices p").textContent(), "Recent fields");
  assert.equal(await el('[data-action="set-group"][data-value="service"]').count(), 1);
  await click("set-group", "");
  await done();
  await click("chart-menu");
  assert.equal(await page.locator('[data-action="stacked"]').count(), 0);
  await click("collapse-chart");
  await page.reload();
  await done();
  assert.ok(await el("#chart").isHidden());
  await click("row-group");
  await click("set-row-group", "");
  assert.equal(await page.locator(".group-head").count(), 0);
  assert.equal(await page.locator(".group-event").count(), 100);
  await click("workspace");
  await el("#account-input").fill("1337");
  await click("apply-tenant");
  await done();
  await click("group");
  assert.doesNotMatch(await el("#group-choices").textContent(), /service|region/);
});

test("grouped messages honor numeric severity and limit links to explicit web destinations", async (t) => {
  const payload = {
    _msg: "[Open log](https://example.org/detail) [bad](javascript:alert(1)) ![asset](http://example.org/icon) http://example.org/bare <script>",
    app: "test",
    severity_number: "21",
    severity_text: "info",
  };
  const response = await fetch(base + "insert/jsonline", {
    method: "POST",
    headers: { AccountID: "373" },
    body: JSON.stringify(payload),
  });
  assert.ok(response.ok);
  const { page, click, el, done, query } = await open(t, "?tenant=373:0&view=groups");
  assert.equal(await el(".group-event .level.error").textContent(), "fatal");
  assert.equal(await el(".group-text a").getAttribute("href"), "https://example.org/detail");
  assert.equal(await page.locator(".group-text :is(img,script,a)").count(), 1);
  assert.match(await el(".group-text").textContent(), /javascript:alert/);
  await query("* | fields app");
  assert.match(await el(".group-text").textContent(), /app=test/);
  await query("* | fields app,severity_text");
  await click("columns");
  await click("select-columns", "0");
  await el('.column-list input[value="severity_text"]').check();
  await click("apply-columns");
  await query("* | fields app");
  assert.equal(await el(".group-text").textContent(), "—");
  await click("view", "logs");
  await done();
  await click("columns");
  await click("select-columns", "0");
  await el("#find-column").fill("app");
  await click("select-columns", "1");
  await click("apply-columns");
  assert.deepEqual(JSON.parse(new URL(page.url()).searchParams.get("columns")), ["app"]);
  await page.reload();
  await done();
  assert.equal(await page.locator("th[data-key]").count(), 1);
  assert.equal(await el("th[data-key]").getAttribute("data-key"), "app");
});

test("settings bound large pages across tabs, limit ANSI rendering and preserve the stored message", async (t) => {
  const message =
    "\x1b[31;1mRED\x1b[0m > \x1b[38;2;21;115;41mgreen\x1b[0m [help](https://example.org) <script>alert(1)</script>";
  const response = await fetch(base + "insert/jsonline", {
    method: "POST",
    headers: { AccountID: "381" },
    body: JSON.stringify({ _msg: message, app: "ansi" }),
  });
  assert.equal(response.ok, true);
  const { page, el, click, done } = await open(t, "?tenant=381:0");
  assert.ok((await el(".message").textContent()).includes("␛"));
  await click("settings");
  await el("#pref-ansi").check();
  await el("#pref-links").uncheck();
  await el('[name="icon-choice"][value=Forest]').check();
  await click("save-settings");
  assert.equal(await page.locator(".message a, .message script").count(), 0);
  assert.equal(await page.locator(".message .sgr").count(), 2);
  assert.match(await el(".message .sgr").getAttribute("style"), /font-weight:700/);
  assert.match(await el("link[rel=icon]").getAttribute("href"), /^data:image\/svg/);
  await el(".message").click();
  await click("detail-tab", "json");
  assert.equal(JSON.parse(await el("#detail-data pre").textContent())._msg, message);
  await click("detail-close");
  const change = async (n) => {
    await click("page-size");
    await click("custom-size");
    await el("#custom-size").fill(String(n));
    await click("apply-size");
  };
  await change(10001);
  assert.ok(await el("#custom-size").isVisible());
  await el("#custom-size").fill("1001");
  await click("apply-size");
  await el("#pref-skip").check();
  await click("confirm-size");
  await done();
  assert.match(await el(".page-size").textContent(), /1001/);
  const tab = await page.context().newPage();
  await tab.goto(page.url());
  await tab.locator(".page-size").waitFor();
  assert.match(await tab.locator(".page-size").textContent(), /1001/);
  await tab.locator(".topbar [data-action=settings]").click();
  assert.ok(!(await tab.locator("#pref-warn").isChecked()));
  await tab.locator("#pref-warn").check();
  await tab.locator("[data-action=save-settings]").click();
  await tab.close();
  await change(1002);
  await el("#pref-skip").waitFor();
  await click("dismiss");
  assert.match(await el(".page-size").textContent(), /1001/);
  await change(1);
  await done();
  assert.match(await el(".page-size").textContent(), /^1 per page/);
});

test("page exports preserve the column selection and full downloads require a valid ending", async (t) => {
  const { el, click, page, done } = await open(
    t,
    "?sample=1&columns=" + encodeURIComponent(JSON.stringify(["service", "_msg"])),
  );
  await click("page-size");
  await click("custom-size");
  await el("#custom-size").fill("7");
  await click("apply-size");
  await done();
  await click("next");
  await done();
  const messages = await page.locator(".log-row .message").allTextContents();
  const get = async (op, value) => {
    const promise = page.waitForEvent("download");
    await click(op, value);
    const d = await promise;
    return { name: d.suggestedFilename(), text: await readFile(await d.path(), "utf8") };
  };
  await click("export");
  const selected = JSON.parse((await get("page-download", "json")).text);
  assert.equal(selected.length, 7);
  assert.deepEqual(Object.keys(selected[0]), ["service", "_msg"]);
  assert.deepEqual(
    selected.map((x) => x._msg),
    messages,
  );
  await click("export");
  const csv = await get("page-download", "csv");
  assert.equal(csv.text.trim().split("\r\n").length, 8);
  assert.equal(csv.text.split("\r\n")[0], '"service","_msg"');
  await click("export");
  await click("export-options");
  await el("#export-rows").selectOption("page");
  await el("#export-type").selectOption("json");
  await el("#export-name").fill("checkout trace.csv");
  const pageFile = await get("confirm-export");
  assert.equal(pageFile.name, "checkout trace.json");
  assert.ok(JSON.parse(pageFile.text)[0]._stream_id);
  await click("export");
  await click("export-options");
  await el("#export-name").fill("incidents");
  const all = await get("confirm-export");
  assert.equal(all.name, "incidents.ndjson");
  assert.ok(all.text.trim().split("\n").length > 6000);
  const files = [];
  page.on("download", (d) => files.push(d));
  await page.route("**/select/logsql/query", async (route) => {
    const source = await route.fetch();
    const payload = await source.body();
    assert.equal(source.headers()["x-open-vlogs-framing"], "chunks-v1");
    // Simulate a proxy returning 200 and all complete rows except the final frame.
    await route.fulfill({
      status: 200,
      headers: {
        "Content-Type": "application/octet-stream",
        "X-Open-VLogs-Framing": "chunks-v1",
        "X-Open-VLogs-Workspace": "sample",
      },
      body: payload.subarray(0, -4),
    });
  });
  await click("export");
  await click("download", "ndjson");
  await el("#dialog [role=alert]").waitFor();
  assert.match(await el("#dialog").textContent(), /before all rows arrived/);
  await click("dismiss");
  assert.equal(files.length, 0);
});

test("a timed-out chart loads aligned slices, keeps the global top group and retries timed-out rows once", async (t) => {
  const end = Math.floor(Date.now() / 60000) * 60000,
    start = end - 16 * 60000;
  // "steady" never wins a two-minute window, but wins the whole interval.
  const rows = [];
  for (let i = 0; i < 8; i++)
    for (let j = 0; j < 5; j++)
      rows.push({
        _time: new Date(start + i * 120000 + 8000 + j),
        service: j < 2 ? "steady" : "burst-" + i,
        _msg: "slice " + i,
      });
  const result = await fetch(base + "insert/jsonline?_stream_fields=service", {
    method: "POST",
    headers: { AccountID: "421" },
    body: rows.map((row) => JSON.stringify(row)).join("\n"),
  });
  assert.ok(result.ok);
  const { el, page, done, click } = await open(
    t,
    `?tenant=421:0&start=${start + 500}&end=${end - 500}&step=60&group=service&top=1`,
  );
  const expected = await page.locator("#legend button").allTextContents();
  assert.deepEqual(expected, ["steady16", "Other (remaining)24"]);
  const volumes = [];
  let first = true,
    logs = 0,
    fault = false;
  let resume;
  const held = new Promise((resolve) => (resume = resolve));
  const timeout = (route) => route.fulfill({ status: 504, body: "context deadline exceeded" });
  await page.route("**/select/logsql/hits", async (route) => {
    const v = new URLSearchParams(route.request().postData());
    if (first) {
      first = false;
      return timeout(route);
    }
    volumes.push([Date.parse(v.get("start")), Date.parse(v.get("end"))]);
    if (volumes.length === 2) await held;
    await route.continue().catch(() => {});
  });
  await page.route("**/select/logsql/query", async (route) => {
    logs++;
    if (fault) {
      fault = false;
      return timeout(route);
    }
    return route.continue();
  });
  await click("refresh");
  try {
    await el('[data-action="hit-focus"]').waitFor();
    await el(".log-row").waitFor();
    assert.match(await el("#hit-status").textContent(), /1\/8 intervals/);
    assert.equal(await el("#event-total").textContent(), "");
    assert.equal(await page.locator(".log-row").count(), 40);
  } finally {
    resume();
  }
  await done();
  assert.equal(volumes.length, 8);
  assert.equal(volumes[0][1], end - 500);
  assert.equal(volumes.at(-1)[0], start + 500);
  for (let i = 1; i < volumes.length; i++) assert.equal(volumes[i][1], volumes[i - 1][0]);
  assert.deepEqual(await page.locator("#legend button").allTextContents(), expected);
  assert.equal(await el("#event-total").textContent(), "40 events");
  fault = true;
  logs = 0;
  first = true;
  await click("refresh");
  await done();
  assert.equal(logs, 2);
  assert.equal(await page.locator(".log-row").count(), 40);
  assert.equal(await el("#notice").textContent(), "");
  await el("#legend button").click({ button: "right" });
  await click("series-exclude");
  await done();
  assert.equal(await page.locator(".log-row").count(), 24);
});

test("chart cancellation leaves the rows usable, keyboard pan and back preserve bounds", async (t) => {
  const end = Date.now() - 1000,
    start = end - 20 * 60000;
  const { page, click, el, done } = await open(t, `?sample=1&start=${start}&end=${end}&step=60`);
  let resume;
  const wait = new Promise((resolve) => (resume = resolve));
  await page.route(
    "**/select/logsql/hits",
    async (route) => {
      await wait;
      await route.continue().catch(() => {});
    },
    { times: 1 },
  );
  try {
    await click("refresh");
    await el('[data-action="hit-stop"]').waitFor();
    await click("hit-stop");
    await done();
    await el('[data-action="retry-volume"]').waitFor();
    assert.equal(await page.locator(".log-row").count(), 100);
  } finally {
    resume();
  }
  await click("retry-volume");
  // The first partial time bucket can be empty. Wait for an actual bar.
  await el("#chart .band path").waitFor();
  await el("#chart").press("ArrowLeft");
  await done();
  assert.equal(+new URL(page.url()).searchParams.get("start"), start - 600000);
  await click("undo-zoom");
  await done();
  assert.equal(+new URL(page.url()).searchParams.get("start"), start);
  assert.equal(+new URL(page.url()).searchParams.get("end"), end);
  await el("#chart").press("+");
  await done();
  assert.equal(+new URL(page.url()).searchParams.get("start"), start + 300000);
});

test("VMUI bookmarks import a released query, absolute window and chart under a path prefix", async (t) => {
  const mounted = await launch(join(dir, "vmui"), ["-http.pathPrefix=/old/logs/"]);
  t.after(() => shutdown(mounted.server));
  const origin = mounted.base + "old/logs/";
  const end = Date.now() - 1000;
  const start = end - 3612333;
  const rows = [start - 1, start, end - 1, end].map((stamp, i) => ({
    _time: new Date(stamp),
    _msg: "entry " + i,
    service: "a+b & c",
    level: "error",
  }));
  assert.ok(
    (
      await fetch(origin + "insert/jsonline?_stream_fields=service", {
        method: "POST",
        body: rows.map((r) => JSON.stringify(r)).join("\n"),
      })
    ).ok,
  );
  const query = 'service:="a+b & c" AND level:error';
  const hash =
    "#/?" +
    new URLSearchParams({
      "g0.end_input": new Date(end).toISOString().replace("Z", "000000Z"),
      "g0.range_input": "1h12s333ms",
      "g0.relative_time": "none",
      query,
      limit: "25",
      view: "table",
      step: "30s",
      groupBy: "level",
      cumulative: "true",
      displayFields: "_msg,service",
      columns: '["_time","_msg","level"]',
    });
  const { page, el, done } = await open(t, hash, 1260, 810, origin);
  const url = new URL(page.url());
  assert.equal(url.hash, "#explore");
  assert.equal(url.pathname, "/old/logs/select/vmui/");
  assert.equal(await el("#query").inputValue(), query);
  assert.deepEqual(
    await page
      .locator(".log-row")
      .allTextContents()
      .then((r) => r.map((s) => s.match(/entry \d/)?.[0])),
    ["entry 2", "entry 1"],
  );
  for (const [key, value] of Object.entries({
    view: "logs",
    start,
    end,
    step: 30,
    group: "level",
    by: "level",
    cumulative: 1,
    display: '["_msg","service"]',
    columns: '["_time","_msg","level"]',
    pageSize: 25,
  }))
    assert.equal(url.searchParams.get(key), String(value), key);
  await page.reload();
  await el(".log-row").waitFor();
  await done();
  assert.match(await el(".page-size").textContent(), /25 per page/);
  assert.equal(await page.locator(".log-row").count(), 2);
  await el('[data-nav="saved"]').click();
  await el("#other").waitFor();
  await page.goBack();
  await el(".log-row").waitFor();
  await done();
  assert.equal(page.url(), url.href);

  await page.evaluate(() => {
    location.hash = "/?query=level%3Aerror&view=group&groupBy=service&displayFields=_msg%2Clevel";
  });
  await el(".group-head").waitFor();
  await done();
  assert.match(await el(".group-head").textContent(), /a\+b & c/);
  assert.match(await el(".group-text").textContent(), /level=error/);
  await page.evaluate(() => {
    location.hash = "/?query=*+%7C+stats+count%28%29+as+n&graph_mode=stats&step=15s";
  });
  await el(".stats-plot").waitFor();
  await done();
  assert.equal(await el("#query").inputValue(), "* | stats count() as n");
  assert.equal(new URL(page.url()).searchParams.get("step"), "15");
});

test("VMUI overview and same-document bookmarks preserve rolling time, navigation and history", async (t) => {
  const { page, el, done } = await open(t, "#/overview");
  await el(".overview-metrics").waitFor();
  const initial = page.url();
  assert.equal(new URL(initial).searchParams.get("range"), "300");
  const hash =
    "#/?g0.end_input=2001-01-01T00%3A00%3A00.000Z&g0.range_input=5m&g0.relative_time=last_1_hour&query=level%3Aerror&view=json";
  await page.evaluate((value) => {
    location.hash = value;
  }, hash);
  await page.waitForURL((u) => u.searchParams.get("view") === "json");
  await done();
  const imported = new URL(page.url());
  assert.equal(imported.searchParams.get("range"), "3600");
  assert.equal(imported.searchParams.has("end"), false);
  assert.equal(await el("#query").inputValue(), "level:error");
  await page.goBack();
  await el(".overview-metrics").waitFor();
  await done();
  assert.equal(page.url(), initial);
  await page.goForward();
  await page.waitForFunction(() => document.querySelector("#query")?.value === "level:error");
  await done();
  assert.equal(page.url(), imported.href);
  await page.evaluate(() => {
    location.hash = "/overview?field=level&field_value=info&field_value=error";
  });
  await el(".overview-metrics").waitFor();
  await done();
  assert.equal(await el("#query").inputValue(), 'level:in("info", "error")');
  assert.equal(await page.evaluate(() => localStorage.getItem("open-vlogs.history.0:0")), null);
});

test("VMUI links never select a different tenant silently or turn URL options into actions", async (t) => {
  const { page, el, click, done } = await open(t, "#saved");
  const requests = [];
  page.on("request", (r) => {
    if (r.method() !== "GET") requests.push(r);
  });
  const query = '_msg:="<img src=x data-action=flush>"';
  const hash =
    "#/?" +
    new URLSearchParams({
      query,
      accountID: "932",
      projectID: "7",
      limit: "50000",
      view: "live",
      action: "flush",
      serverUrl: "http://127.0.0.1:1",
      path: "/internal/force_flush",
      authKey: "ignored",
      sample: "1",
      tenant: "1:1",
      refresh_interval: "1s",
    });
  await page.goto(base + "select/vmui/" + hash);
  await el("dialog[open]").waitFor();
  assert.equal(await page.locator("dialog img").count(), 0);
  assert.equal(requests.length, 0);
  await click("open-bookmark");
  await done();
  assert.match(await el("#workspace").textContent(), /932:7/);
  assert.equal(await el("#query").inputValue(), query);
  assert.equal(await el("#live").getAttribute("aria-pressed"), "false");
  assert.equal(await page.evaluate(() => localStorage.getItem("open-vlogs.tenant")), null);
  assert.doesNotMatch(page.url(), /authKey|serverUrl|internal|refresh_interval/);
  const read = requests.find((r) => r.url().endsWith("/query"));
  assert.equal(new URLSearchParams(read.postData()).get("limit"), "51");
  for (const r of requests) {
    assert.ok(r.url().startsWith(base + "select/logsql/"));
    assert.equal(r.headers().accountid, "932");
    assert.equal(r.headers().projectid, "7");
    assert.equal(r.headers().authorization, undefined);
    assert.doesNotMatch(r.postData(), /authKey|serverUrl|force_flush/);
  }
  requests.length = 0;
  await page.goto(base + "select/vmui/#/?accountID=1&accountID=2&projectID=0");
  await page.getByText(/needs one valid accountID/).waitFor();
  await page.goto(base + "select/vmui/#/?g0.relative_time=none&g0.end_input=invalid&g0.range_input=1h");
  await page.getByText(/Cannot read the VMUI time range/).waitFor();
  await page.route("**/api/workspace", async (route) => {
    const response = await route.fetch();
    const workspace = await response.json();
    await route.fulfill({ response, json: { ...workspace, tenant: { account_id: 8, project_id: 0 } } });
  });
  await page.goto(base + "select/vmui/?tz=UTC" + hash);
  await page.getByText(/requests tenant 932:7/).waitFor();
  assert.match(await el("#workspace").textContent(), /8:0/);
  assert.equal(await page.locator("dialog[open]").count(), 0);
  assert.equal(requests.length, 0);
});

async function copiedLink(page, click) {
  await page.evaluate(() => {
    Object.defineProperty(navigator, "clipboard", {
      configurable: true,
      value: { writeText: async (text) => (window.copied = text) },
    });
  });
  await click("link");
  return new URL(await page.evaluate(() => window.copied));
}

test("a rewriting proxy scopes rows, history, saved queries, links and subsequent reads together", async (t) => {
  for (const [accountid, projectid, service] of [
    ["871", "0", "old"],
    ["872", "7", "new"],
  ]) {
    const r = await fetch(base + "insert/jsonline?_stream_fields=service", {
      method: "POST",
      headers: { accountid, projectid },
      body: JSON.stringify({ service, _msg: service + " incident", [service + "_field"]: "yes" }),
    });
    assert.ok(r.ok);
  }
  const { page, el, click, query, done } = await open(t, "?tenant=871:0");
  await query("old");
  await el(".log-row").waitFor();
  await page.evaluate(() => {
    localStorage.setItem("open-vlogs.history.872:7", JSON.stringify([{ q: "prior", t: 1000 }]));
    localStorage.setItem("open-vlogs.columns.872:7", JSON.stringify(["_msg", "new_field"]));
  });
  const requests = [];
  await page.route("**/select/logsql/*", (route) => {
    const headers = route.request().headers();
    requests.push([headers.accountid, headers.projectid]);
    return route.continue({ headers: { ...headers, accountid: "872", projectid: "7" } });
  });
  await query("_time:1h incident");
  assert.match(await el("#workspace").textContent(), /872:7/);
  assert.equal(await el(".message").textContent(), "new incident");
  assert.doesNotMatch(await el("#facet-list").textContent(), /old_field/);
  assert.ok(await el('th[data-key="new_field"]').isVisible());
  const link = await copiedLink(page, click);
  assert.equal(link.href, page.url());
  assert.equal(link.searchParams.get("tenant"), "872:7");
  assert.equal(link.searchParams.get("query"), "_time:1h incident");
  await click("save");
  assert.match(await el("#dialog").textContent(), /tenant 872:7/);
  await el("#saved-name").fill("Rewritten");
  await click("confirm-save");
  requests.length = 0;
  await click("refresh");
  await done();
  await click("view", "stats");
  await done();
  await click("view", "overview");
  await done();
  assert.ok(requests.length >= 12);
  for (const pair of requests) assert.deepEqual(pair, ["872", "7"]);
  const local = await page.evaluate(() => {
    const get = (key) => JSON.parse(localStorage.getItem("open-vlogs." + key));
    return [
      get("tenant"),
      get("saved")[0].scope,
      ...["871:0", "872:7"].map((id) => get("history." + id).map((x) => x.q)),
    ];
  });
  assert.deepEqual(local, ["872:7", "872:7", ["old"], ["_time:1h incident", "prior"]]);
  await el("[data-nav=saved]").click();
  await el(".saved-row").waitFor();
  assert.match(await el("#other").textContent(), /Rewritten/);
});

test("invalid, conflicting and pinned response tenants fail closed without changing saved scope", async (t) => {
  const { page, el, query, done } = await open(t, "?tenant=873:0");
  let returned;
  await page.route("**/select/logsql/query", async (route) => {
    await route.fulfill({ status: 200, headers: returned, body: '{"_msg":"wrong tenant"}\n' });
  });
  for (returned of [
    { accountid: "874" },
    { projectid: "9", accountid: "4294967296" },
    { projectid: "9, 9", accountid: "874" },
    { projectid: "-1", accountid: "874" },
    { projectid: "9", accountid: "874" },
  ]) {
    await query("sensitive");
    assert.match(await el("#notice").textContent(), /Invalid AccountID|Conflicting tenant/);
    assert.match(await el("#workspace").textContent(), /873:0/);
    assert.equal(await el("#rows").textContent(), "");
    assert.equal(await el("#facet-list").textContent(), "");
    assert.equal(await el("#legend").textContent(), "");
    assert.equal(new URL(page.url()).searchParams.get("tenant"), "873:0");
    assert.deepEqual(
      await page.evaluate(() => Object.keys(localStorage).filter((k) => /history|tenant/.test(k))),
      [],
    );
  }
  await page.route("**/api/workspace", async (route) => {
    const response = await route.fetch();
    await route.fulfill({
      response,
      json: { ...(await response.json()), tenant: { account_id: 876, project_id: 3 } },
    });
  });
  await page.goto(base + "select/vmui/?tenant=873:0");
  await el("#notice").waitFor();
  await done();
  assert.match(await el("#workspace").textContent(), /876:3/);
  assert.match(await el("#notice").textContent(), /Conflicting tenant/);
  assert.equal(await el("#rows").textContent(), "");
});

test("late tenant headers cannot switch a new workspace or leak its previous rows", async (t) => {
  const { page, el, click, done } = await open(t, "?tenant=877:2");
  // Delay delivery after fetch has already fulfilled, even if the original
  // controller has been aborted before the application reads the headers.
  await page.evaluate(() => {
    const fetch = window.fetch;
    window.fetch = async (url, options) => {
      if (url.endsWith("/query") && options.headers.AccountID === "877") {
        await new Promise((resolve) => (window.releaseQuery = resolve));
        return new Response('{"_msg":"late result"}\n', {
          headers: { AccountID: "878", ProjectID: "3" },
        });
      }
      return fetch(url, options);
    };
  });
  await click("refresh");
  await page.waitForFunction(() => !!window.releaseQuery);
  assert.ok(await el("[data-action=save]").isDisabled());
  assert.ok(await el("[data-action=link]").isDisabled());
  await click("workspace");
  await el("#account-input").fill("879");
  await click("apply-tenant");
  await done();
  await page.evaluate(() => window.releaseQuery());
  await el("#rows .empty").waitFor();
  assert.match(await el("#workspace").textContent(), /879:2/);
  assert.equal(new URL(page.url()).searchParams.get("tenant"), "879:2");
  assert.equal(
    await page.evaluate(() => JSON.parse(localStorage.getItem("open-vlogs.tenant"))),
    "879:2",
  );
  assert.equal(await el("#notice").textContent(), "");
});

test("a rewritten VMUI chart bookmark keeps tenant confirmation temporary and sample isolated", async (t) => {
  const { page, el, click, done } = await open(t, "#saved");
  const requests = [];
  await page.route("**/select/logsql/*", (route) => {
    const request = route.request();
    const headers = request.headers();
    requests.push(request);
    if (headers["x-open-vlogs-workspace"]) return route.continue();
    return route.continue({ headers: { ...headers, accountid: "880", projectid: "4294967295" } });
  });
  await page.goto(base + "select/vmui/#/?accountID=881&projectID=5&query=incident&hide_logs=true");
  await el("dialog[open]").waitFor();
  assert.equal(requests.length, 0);
  await click("open-bookmark");
  await done();
  assert.match(await el("#workspace").textContent(), /880:4294967295/);
  assert.equal(new URL(page.url()).searchParams.get("tenant"), "880:4294967295");
  assert.equal(await el("#toggle-logs").getAttribute("aria-expanded"), "false");
  assert.ok(requests.some((r) => r.url().endsWith("/hits")));
  assert.ok(!requests.some((r) => r.url().endsWith("/query")));
  await click("workspace");
  await click("sample");
  await done();
  assert.match(await el("#workspace").textContent(), /Sample data/);
  assert.ok(!new URL(page.url()).searchParams.has("tenant"));
  assert.deepEqual(
    await page.evaluate(() => Object.keys(localStorage).filter((k) => /history|tenant/.test(k))),
    [],
  );
});

test("chart-only uses no row requests through filters, zoom, refresh, split volumes or navigation", async (t) => {
  const { page, click, el, done } = await open(t, "?sample=1");
  const plot = el("#chart");
  const normalHeight = (await plot.boundingBox()).height;
  const toggle = page.getByRole("button", { name: "Hide logs" });
  const reads = [];
  page.on("request", (r) => {
    if (r.url().includes("/select/logsql/"))
      reads.push({ api: r.url().split("/").at(-1), params: new URLSearchParams(r.postData()) });
  });
  const calls = (api) => reads.filter((r) => r.api === api);
  await toggle.focus();
  await page.keyboard.press("Space");
  await done();
  const show = page.getByRole("button", { name: "Show logs" });
  assert.equal(await show.getAttribute("aria-expanded"), "false");
  assert.ok(await show.evaluate((b) => b === document.activeElement));
  assert.ok((await plot.boundingBox()).height > normalHeight * 1.5);
  for (const selector of ["#rows", "#pagination", "[data-action=columns]", "[data-action=export]"])
    assert.ok(await el(selector).isHidden());
  assert.equal(await el("#rows").textContent(), "");
  assert.equal(await el("#pagination").textContent(), "");
  await click("sidebar", "streams");
  await el(".stream-selector").click();
  await done();
  await el(".pill.stream-tag").waitFor();
  await click("unfilter");
  await done();
  await click("sidebar", "fields");
  await el('[title="Filter for warn"]').click();
  await done();
  await click("view", "json");
  await click("view", "groups");
  await click("view", "logs");
  await plot.press("+");
  await done();
  await el('[data-action="undo-zoom"]').waitFor();
  const link = await copiedLink(page, click);
  assert.equal(link.searchParams.get("hide_logs"), "true");
  assert.ok(link.searchParams.has("start"));
  assert.match(link.searchParams.get("query"), /warn/);
  let split = 0;
  await page.route("**/select/logsql/hits", (route) => {
    if (++split === 1)
      return route.fulfill({
        status: 504,
        headers: { "X-Open-VLogs-Workspace": "sample" },
        body: "timeout",
      });
    return route.continue();
  });
  await click("refresh");
  await done();
  assert.ok(split >= 3);
  assert.match(await el("#event-total").textContent(), /events/);
  await el("[data-nav=saved]").click();
  await el("#other h1").waitFor();
  await el("[data-nav=explore]").click();
  await el("#chart svg").waitFor();
  await done();
  await page.reload();
  await el("#chart svg").waitFor();
  await done();
  assert.ok(await show.isVisible());
  assert.equal(calls("query").length, 0);
  assert.ok(calls("facets").length >= 6);
  const lastVolume = calls("hits").at(-1).params;
  await el("#query").fill("unexecuted draft");
  await show.press("Enter");
  assert.equal(await el("#query").inputValue(), "unexecuted draft");
  await done();
  assert.equal(await toggle.getAttribute("aria-expanded"), "true");
  assert.equal(calls("query").length, 1);
  const rows = calls("query")[0].params;
  for (const k of ["start", "end", "time", "query"]) assert.equal(rows.get(k), lastVolume.get(k));
  assert.ok(!new URL(page.url()).searchParams.has("hide_logs"));
  await el(".level.warn").waitFor();
  assert.equal(await page.locator(".log-row .level:not(.warn)").count(), 0);
});

test("chart-only discards an in-flight table, survives auto refresh and restores the current page bounds", async (t) => {
  const { page, click, el, done, query } = await open(t, "?sample=1&view=json");
  await el(".json-list pre").waitFor();
  let rows = 0;
  let resume;
  const held = new Promise((resolve) => (resume = resolve));
  await page.route("**/select/logsql/query", async (route) => {
    if (++rows === 1) {
      await held;
      return route.fulfill({ status: 504, body: "timeout" }).catch(() => {});
    }
    return route.continue();
  });
  const pending = page.waitForRequest("**/select/logsql/query");
  await click("refresh");
  await pending;
  try {
    await click("toggle-logs");
    await done();
  } finally {
    resume();
  }
  await query("level:error");
  await el("#query").fill("level:warn");
  await click("auto");
  await click("set-auto", "5");
  const refresh = await page.waitForRequest("**/select/logsql/hits", { timeout: 9000 });
  assert.equal(new URLSearchParams(refresh.postData()).get("query"), "level:error");
  await done();
  await click("set-auto", "0");
  assert.equal(rows, 1);
  assert.equal(await el("#rows").textContent(), "");
  assert.equal(await el("#cost").textContent(), "");
  assert.equal(await el("#notice").textContent(), "");
  await click("toggle-logs");
  await done();
  assert.equal(rows, 2);
  assert.match(await el(".json-list pre").textContent(), /error/);
  assert.equal(await el("#query").inputValue(), "level:warn");
});

test("mobile chart-only disclosure works with collapsed charts and leaves analysis views usable", async (t) => {
  const { page, click, el, done } = await open(t, "?sample=1&view=groups", 360, 780);
  await click("chart-menu");
  await click("collapse-chart");
  assert.ok(await el("#chart").isHidden());
  await click("toggle-logs");
  await done();
  await el("#chart svg").waitFor();
  for (const width of [320, 390, 768, 1024, 320]) {
    await page.setViewportSize({ width, height: 780 });
    const box = await el("#toggle-logs").boundingBox();
    assert.ok(box.x >= 0 && box.x + box.width <= width && box.y + box.height <= 780);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width);
  }
  await page.setViewportSize({ width: 390, height: 780 });
  await click("filters");
  await el('[title="Filter for error"]').click();
  await done();
  await click("view", "stats");
  await done();
  await el(".stats-table").waitFor();
  assert.ok(await el("#toggle-logs").isHidden());
  await click("view", "groups");
  await done();
  await el("#chart svg").waitFor();
  await click("toggle-logs");
  await done();
  assert.ok(await el("#chart").isHidden());
  await el(".group-event").waitFor();
  assert.ok(await el('[data-action="row-group"]').isVisible());
  await click("view", "overview");
  await el(".overview-metrics").waitFor();
  assert.ok(await el("#toggle-logs").isHidden());
});

test("time-range headers apply before fan-out and headerless legacy reads retain the requested tenant", async (t) => {
  const { page, el, query, click, done } = await open(t, "?tenant=882:12");
  const seen = [];
  await page.route("**/select/logsql/*", async (route) => {
    const request = route.request();
    const { accountid, projectid } = request.headers();
    seen.push([request.url().split("/").at(-1), accountid, projectid]);
    const response = await route.fetch();
    const headers = response.headers();
    if (request.url().endsWith("/query_time_range")) {
      headers.accountid = "0000000000";
      headers.projectid = "13";
    } else {
      delete headers.accountid;
      delete headers.projectid;
    }
    return route.fulfill({ response, headers });
  });
  await query("_time:5m incident");
  assert.deepEqual(seen.shift(), ["query_time_range", "882", "12"]);
  assert.ok(seen.some(([name]) => name === "query"));
  assert.ok(seen.some(([name]) => name === "hits"));
  for (const [, account, project] of seen) assert.deepEqual([account, project], ["0", "13"]);
  assert.match(await el("#workspace").textContent(), /0:13/);
  assert.equal(await el("#notice").textContent(), "");
  await click("workspace");
  await el("#project-input").fill("14");
  await click("apply-tenant");
  await done();
  assert.match(await el("#workspace").textContent(), /0:14/);
  assert.equal(await el("#notice").textContent(), "");
});

async function insertEvent(accountid, message) {
  const response = await fetch(base + "insert/jsonline", {
    method: "POST",
    headers: { accountid },
    body: JSON.stringify({ _msg: message }),
  });
  assert.ok(response.ok);
}
const scopeWrites = (page) =>
  page.evaluate(() => Object.keys(localStorage).filter((key) => /^open-vlogs\.(tenant|history\.)/.test(key)));

test("a proxy cannot substitute tenant rows for sample data or sample rows for a tenant", async (t) => {
  await insertEvent("451", "private451");
  for (const sample of [true, false]) {
    const { page, el, query } = await open(t, sample ? "?sample=1" : "?tenant=451:0");
    await el(".log-row").waitFor();
    await page.route("**/select/logsql/*", (route) => {
      const headers = route.request().headers();
      headers["x-open-vlogs-workspace"] = sample ? undefined : "sample";
      headers.accountid = "451";
      return route.continue({ headers });
    });
    await query(sample ? "private451" : "level:error");
    assert.match(await el("#notice").textContent(), /workspace response headers/);
    assert.equal(await el("#rows").textContent(), "");
    assert.equal(await el("#facet-list").textContent(), "");
    assert.equal(await el("#event-total").textContent(), "");
    assert.deepEqual(await scopeWrites(page), []);
    assert.match(await el("#workspace").textContent(), sample ? /Sample/ : /451:0/);
  }
});

test("connection refresh replaces a pinned tenant's rows, history and link before repaint", async (t) => {
  await insertEvent("452", "private452");
  await insertEvent("453", "private453");
  const { page, el, click, query, done } = await open(t, "?tenant=452:0");
  let pin = 452;
  await page.route("**/api/workspace", async (route) => {
    const response = await route.fetch();
    await route.fulfill({
      response,
      json: { ...(await response.json()), tenant: { account_id: pin, project_id: 0 } },
    });
  });
  await page.reload();
  await el(".log-row").waitFor();
  await done();
  await query("private452");
  assert.equal(await el(".message").textContent(), "private452");
  await page.evaluate(() =>
    localStorage.setItem("open-vlogs.history.453:0", JSON.stringify([{ q: "prior453", t: 1000 }])),
  );
  pin = 453;
  await click("connection");
  await click("refresh-status");
  await page.getByText("Tenant 453:0", { exact: true }).waitFor();
  await click("theme");
  await done();
  assert.equal(await el(".message").textContent(), "private453");
  assert.equal(await el("#query").inputValue(), "*");
  assert.equal(new URL(page.url()).searchParams.get("tenant"), "453:0");
  assert.ok(!page.url().includes("private452"));
  await click("history");
  assert.deepEqual(await page.locator("#dialog code").allTextContents(), ["prior453"]);
  assert.equal(await page.evaluate(() => localStorage.getItem("open-vlogs.tenant")), null);
});

test("HTTP errors respect rewritten tenant headers and headerless errors cannot create history", async (t) => {
  const { page, el, query } = await open(t, "?tenant=454:0");
  const invalid = "level:(";
  const replies = [];
  await page.route("**/select/logsql/*", async (route) => {
    const response = await route.fetch({ headers: { ...route.request().headers(), accountid: "455" } });
    replies.push([response.status(), response.headers().accountid]);
    return route.fulfill({ response });
  });
  await query(invalid);
  assert.deepEqual(replies, Array.from({ length: 4 }, () => [400, "455"]));
  assert.match(await el("#workspace").textContent(), /455:0/);
  assert.equal(new URL(page.url()).searchParams.get("tenant"), "455:0");
  const history = () => page.evaluate(() => JSON.parse(localStorage.getItem("open-vlogs.history.455:0")));
  assert.deepEqual((await history()).map((item) => item.q), [invalid]);
  assert.equal(await page.evaluate(() => localStorage.getItem("open-vlogs.history.454:0")), null);
  await page.unroute("**/select/logsql/*");
  await page.route("**/select/logsql/*", (route) => route.fulfill({ status: 503, body: "offline" }));
  await query("unverified");
  await query("_time:1h unverified");
  assert.deepEqual((await history()).map((item) => item.q), [invalid]);
});

test("a failed facet request still waits for delayed conflicting field names before saving scope", async (t) => {
  await insertEvent("457", "incident457");
  const { page, el, done } = await open(t, "?tenant=456:0");
  let release;
  const held = new Promise((resolve) => (release = resolve));
  await page.route("**/select/logsql/*", async (route) => {
    const api = route.request().url().split("/").at(-1);
    if (api === "facets") return route.fulfill({ status: 503, body: "offline" });
    if (api === "field_names") await held;
    return route.continue({
      headers: { ...route.request().headers(), accountid: api === "field_names" ? "458" : "457" },
    });
  });
  try {
    await el("#query").fill("incident457");
    await el("#query").press("Control+Enter");
    await el(".log-row").waitFor();
    await el("#chart svg").waitFor();
    assert.ok(await el("[data-action=save]").isDisabled());
    assert.deepEqual(await scopeWrites(page), []);
  } finally {
    release();
  }
  await el("#notice").waitFor();
  await done();
  assert.match(await el("#notice").textContent(), /Conflicting tenant/);
  assert.equal(new URL(page.url()).searchParams.get("tenant"), "456:0");
  assert.equal(await el("#rows").textContent(), "");
  assert.equal(await el("#event-total").textContent(), "");
  assert.deepEqual(await scopeWrites(page), []);
});

test("cancelling pending rows after volume completes never restores a previous query's rows", async (t) => {
  await insertEvent("459", "FIRST");
  await insertEvent("459", "SECOND");
  const { page, el, click, query, done } = await open(t, "?tenant=459:0");
  await query("FIRST");
  assert.equal(await el(".message").textContent(), "FIRST");
  let release;
  const held = new Promise((resolve) => (release = resolve));
  await page.route("**/select/logsql/query", async (route) => {
    await held;
    await route.continue().catch(() => {});
  });
  try {
    await el("#query").fill("SECOND");
    await el("#query").press("Control+Enter");
    await el("#chart svg").waitFor();
    assert.equal(await el("#event-total").textContent(), "1 event");
    await click("run");
    await done();
    assert.equal(new URL(page.url()).searchParams.get("query"), "SECOND");
    assert.match(await el("#rows").textContent(), /Query cancelled/);
    await click("view", "json");
    assert.doesNotMatch(await el("#rows").textContent(), /FIRST/);
    assert.equal(await el("#cost").textContent(), "");
  } finally {
    release();
  }
});

test("Save previews or stores the editor draft without changing the query used by Show logs", async (t) => {
  const { page, el, click, query, done } = await open(t, "?sample=1&hide_logs=true");
  await query("level:error");
  await el("#query").fill("level:warn");
  await click("save");
  assert.equal(await el("#dialog pre").textContent(), "level:warn");
  await click("dismiss");
  await el("#query").press("Control+s");
  await el("#saved-name").fill("Warnings");
  await click("confirm-save");
  const saved = await page.evaluate(() => JSON.parse(localStorage.getItem("open-vlogs.saved")));
  assert.deepEqual(saved, [{ name: "Warnings", query: "level:warn", scope: "sample" }]);
  const rows = page.waitForRequest("**/select/logsql/query");
  await click("toggle-logs");
  assert.equal(new URLSearchParams((await rows).postData()).get("query"), "level:error");
  await done();
  assert.equal(await el("#query").inputValue(), "level:warn");
  assert.equal(new URL(page.url()).searchParams.get("query"), "level:error");
  await el(".level.error").waitFor();
  assert.equal(await page.locator(".log-row .level:not(.error)").count(), 0);
});

test("initial label and stream reads must agree before a search is recorded", async (t) => {
  const r = await fetch(base + "insert/jsonline?_stream_fields=service", {
    method: "POST",
    headers: { accountid: "460" },
    body: JSON.stringify({ service: "api", _msg: "incident460" }),
  });
  assert.ok(r.ok);
  for (const [sidebar, ready, api] of [
    ["labels", "[data-action=label-toggle]", "stream_field_names"],
    ["streams", ".stream-selector", "stats_query"],
  ]) {
    const { page, el, click, done } = await open(t, "?tenant=460:0");
    await click("sidebar", sidebar);
    await el(ready).waitFor();
    let release;
    const held = new Promise((resolve) => (release = resolve));
    const path = "**/select/logsql/" + api;
    await page.route(path, async (route) => {
      await held;
      return route.continue({ headers: { ...route.request().headers(), accountid: "461" } });
    });
    try {
      const started = page.waitForRequest(path);
      await el("#query").fill("incident460");
      await el("#query").press("Control+Enter");
      await started;
      await el(".log-row").waitFor();
      await el("#chart svg").waitFor();
      assert.ok(await el("[data-action=save]").isDisabled());
      assert.deepEqual(await scopeWrites(page), []);
    } finally {
      release();
    }
    await el("#notice").waitFor();
    await done();
    assert.match(await el("#notice").textContent(), /Conflicting tenant/);
    assert.equal(await el("#rows").textContent(), "");
    assert.deepEqual(await scopeWrites(page), []);
  }
});

test("sample marker requires absent IDs or the complete numeric zero pair", async (t) => {
  await insertEvent("921", "private921");
  const { page, el, query, click, done } = await open(t, "?sample=1");
  await el(".log-row").waitFor();
  let ids;
  await page.route("**/select/logsql/query", async (route) => {
    const marker = { "x-open-vlogs-workspace": "sample" };
    if (ids === undefined) {
      const headers = route.request().headers();
      delete headers["x-open-vlogs-workspace"];
      const response = await route.fetch({ headers: { ...headers, accountid: "921", projectid: "0" } });
      assert.equal(response.headers().accountid, "921");
      assert.match(await response.text(), /private921/);
      return route.fulfill({ response, headers: { ...response.headers(), ...marker } });
    }
    return route.fulfill({ headers: { ...marker, ...ids }, body: '{"_msg":"synthetic"}\n' });
  });
  for (ids of [
    undefined,
    { accountid: "0" },
    { projectid: "0" },
    { accountid: "0", projectid: "1" },
    { accountid: "bad", projectid: "0" },
  ]) {
    await query("private921");
    assert.match(await el("#notice").textContent(), /workspace response headers/);
    assert.equal(await el("#rows").textContent(), "");
    assert.equal(await el("#facet-list").textContent(), "");
    assert.equal(await el("#event-total").textContent(), "");
    assert.deepEqual(await scopeWrites(page), []);
  }
  for (ids of [{}, { accountid: "00", projectid: "0" }]) {
    await click("refresh");
    await done();
    assert.equal(await el(".message").textContent(), "synthetic");
    assert.equal(await el("#notice").textContent(), "");
  }
});

// Hold one conflicting response past the transition, even if fetch is
// aborted. Only the first search gets rewritten. Its successor must choose
// the right request headers itself.
async function pendingRewrite({ page, el }, account, query) {
  await page.evaluate((account) => {
    const fetch = window.fetch;
    window.fetch = async (url, options) => {
      if (!url.includes("/select/logsql/")) return fetch(url, options);
      if (url.endsWith("/field_names")) {
        window.fieldsSignal = options.signal;
        await new Promise((resolve) => (window.releaseFields = resolve));
        return new Response('{"values":[{"value":"late_field"}]}', {
          headers: { AccountID: "929", ProjectID: "0" },
        });
      }
      return fetch(url, { ...options, headers: { ...options.headers, AccountID: account } });
    };
    window.endRewrite = () => {
      window.fetch = fetch;
    };
  }, account);
  await el("#query").fill(query);
  await el("#query").press("Control+Enter");
  await page.waitForFunction(() => !!window.releaseFields);
  await page.getByText("Tenant " + account + ":0", { exact: true }).waitFor();
  await el("#chart svg").waitFor();
  await page.evaluate(() => window.endRewrite());
  assert.ok(await el("[data-action=save]").isDisabled());
  return async () => {
    assert.ok(
      await page.evaluate(() => {
        window.releaseFields();
        return window.fieldsSignal.aborted;
      }),
      "old search must be cancelled",
    );
    assert.doesNotMatch(await el("#facet-list").textContent(), /late_field/);
  };
}

test("a new pin matching a provisional rewrite cancels the old search and enforces the pin", async (t) => {
  await insertEvent("922", "private922");
  await insertEvent("923", "private923");
  const ui = await open(t, "?tenant=922:0");
  const { page, el, click, done, query } = ui;
  const release = await pendingRewrite(ui, "923", "private923");
  await el(".log-row").waitFor();
  await page.route("**/api/workspace", async (route) => {
    const response = await route.fetch();
    return route.fulfill({
      response,
      json: { ...(await response.json()), tenant: { account_id: 923, project_id: 0 } },
    });
  });
  await click("connection");
  await click("refresh-status");
  await page.waitForFunction(() => document.querySelector("#query").value === "*");
  await release();
  await done();
  assert.equal(await el(".message").textContent(), "private923");
  assert.deepEqual(await scopeWrites(page), []);
  await page.route("**/select/logsql/*", (route) =>
    route.continue({ headers: { ...route.request().headers(), accountid: "922" } }),
  );
  await query("private922");
  assert.match(await el("#notice").textContent(), /Conflicting tenant/);
  assert.equal(await el("#rows").textContent(), "");
  assert.equal(new URL(page.url()).searchParams.get("tenant"), "923:0");
  await click("workspace");
  assert.equal(await el("#account-input").inputValue(), "923");
  assert.ok(await el("#account-input").isDisabled());
  assert.deepEqual(await scopeWrites(page), []);
  await click("dismiss");
  await page.unroute("**/select/logsql/*");
  await page.unroute("**/api/workspace");
  await click("connection");
  await click("refresh-status");
  await page.getByText("Tenant 922:0", { exact: true }).waitFor();
  await done();
  assert.equal(await el("#query").inputValue(), "*");
  assert.equal(await el(".message").textContent(), "private922");
  assert.deepEqual(await scopeWrites(page), []);
});

test("Show logs commits a provisional rewrite only after the replacement search verifies it", async (t) => {
  await insertEvent("928", "private928");
  const ui = await open(t, "?tenant=927:0&hide_logs=true");
  const { page, el, click, done, query } = ui;
  await page.evaluate(() => localStorage.setItem("open-vlogs.tenant", JSON.stringify("927:0")));
  const saved = () => page.evaluate(() => JSON.parse(localStorage.getItem("open-vlogs.tenant")));
  const release = await pendingRewrite(ui, "928", "private928");
  assert.equal(await saved(), "927:0");
  const rows = page.waitForRequest("**/select/logsql/query");
  await click("toggle-logs");
  assert.equal((await rows).headers().accountid, "928");
  await done();
  await release();
  assert.equal(await el(".message").textContent(), "private928");
  assert.equal(new URL(page.url()).searchParams.get("tenant"), "928:0");
  assert.equal(await saved(), "928:0");
  assert.deepEqual(await scopeWrites(page), ["open-vlogs.tenant"]);
  await query("private928");
  assert.deepEqual((await scopeWrites(page)).sort(), ["open-vlogs.history.928:0", "open-vlogs.tenant"]);
  await page.goto(base + "select/vmui/");
  await el(".log-row").waitFor();
  assert.equal(await el(".message").textContent(), "private928");
});

test("pin transitions distinguish a matching new pin, an unchanged pin and removal during a read", async (t) => {
  await insertEvent("924", "private924");
  const ui = await open(t, "?tenant=924:0");
  const { page, click, el, done, query } = ui;
  const check = async () => {
    await click("connection");
    await click("refresh-status");
  };
  await query("private924");
  // An earlier check completes last. It must not re-pin the workspace.
  await page.evaluate(() => {
    const fetch = window.fetch;
    window.fetch = async (url, options) => {
      const response = await fetch(url, options);
      if (!url.endsWith("/api/workspace")) return response;
      window.fetch = fetch;
      const workspace = await response.json();
      await new Promise((resolve) => (window.releaseCheck = resolve));
      return Response.json({ ...workspace, tenant: { account_id: 925, project_id: 0 } });
    };
  });
  await check();
  await page.waitForFunction(() => !!window.releaseCheck);
  await page.route("**/api/workspace", async (route) => {
    const response = await route.fetch();
    return route.fulfill({
      response,
      json: { ...(await response.json()), tenant: { account_id: 924, project_id: 0 } },
    });
  });
  await check();
  await page.waitForFunction(() => document.querySelector("#query").value === "*");
  await done();
  await query("private924");
  const checked = page.waitForResponse("**/api/workspace");
  await check();
  await checked;
  await click("workspace");
  assert.ok(await el("#account-input").isDisabled());
  assert.equal(await el("#query").inputValue(), "private924");
  await click("dismiss");
  const release = await pendingRewrite(ui, "924", "private924");
  await page.unroute("**/api/workspace");
  await check();
  await page.waitForFunction(() => document.querySelector("#query").value === "*");
  await release();
  await done();
  await page.evaluate(() => window.releaseCheck());
  await click("workspace");
  assert.ok(await el("#account-input").isEnabled());
  assert.equal(await el("#account-input").inputValue(), "924");
  assert.equal(await el(".message").textContent(), "private924");
  assert.deepEqual(await scopeWrites(page), ["open-vlogs.history.924:0"]);
});

test("abandoning a provisional rewrite clears its rows and restores the committed scope", async (t) => {
  await insertEvent("926", "private926");
  for (const transition of ["cancel", "cancel-error", "saved", "conflict", "offline"]) {
    const ui = await open(t, "?tenant=920:0");
    const { page, el, click, done, query } = ui;
    if (transition === "cancel-error")
      await page.route("**/select/logsql/query", (route) =>
        route.fulfill({ status: 400, headers: { accountid: "926", projectid: "0" }, body: "private926" }),
      );
    const release = await pendingRewrite(ui, "926", "private926");
    if (transition === "cancel-error") await el("#notice:text-is('private926')").waitFor();
    else await el(".log-row").waitFor();
    if (transition.startsWith("cancel")) {
      await click("run");
      await done();
      assert.equal(await el("#notice").textContent(), "");
    } else if (transition === "saved") {
      await el("[data-nav=saved]").click();
      await el("#other h1").waitFor();
      assert.match(await el("#other").textContent(), /Tenant 920:0/);
    } else {
      if (transition === "offline")
        await page.route("**/select/logsql/*", (route) => route.fulfill({ status: 503, body: "offline" }));
      else
        await page.route("**/select/logsql/query", (route) =>
          route.continue({ headers: { ...route.request().headers(), accountid: "929" } }),
        );
      await query("private926");
      assert.match(await el("#notice").textContent(), /No response confirmed|Conflicting tenant/);
    }
    await release();
    assert.match(await el("#workspace").textContent(), /920:0/);
    assert.equal(new URL(page.url()).searchParams.get("tenant"), "920:0");
    assert.equal(await el("#rows").textContent(), "");
    assert.equal(await el("#event-total").textContent(), "");
    assert.equal(await el("#facet-list").textContent(), "");
    assert.deepEqual(await scopeWrites(page), []);
  }
});

test("provisional chart facets cannot carry a rewritten tenant's filter through cancellation", async (t) => {
  const response = await fetch(base + "insert/jsonline?_stream_fields=service", {
    method: "POST",
    headers: { accountid: "931" },
    body: JSON.stringify({ service: "only931", _msg: "incident" }),
  });
  assert.ok(response.ok);
  const { page, el, click, done } = await open(t, "?tenant=930:0&hide_logs=true");
  const requests = [];
  page.on("request", (req) => {
    if (req.url().includes("/select/logsql/"))
      requests.push([req.url().split("/").at(-1), req.headers().accountid, req.postData()]);
  });
  let release;
  const held = new Promise((resolve) => (release = resolve));
  const path = "**/select/logsql/*";
  await page.route(path, async (route) => {
    if (route.request().url().endsWith("/hits")) await held;
    await route
      .continue({ headers: { ...route.request().headers(), accountid: "931" } })
      .catch(() => {});
  });
  try {
    await el("#query").fill("incident");
    await el("#query").press("Control+Enter");
    const facet = el('#facet-list [data-action=include][data-value*="only931"]');
    await facet.waitFor();
    assert.match(await el("#workspace").textContent(), /931:0/);
    // Exercise pointer hit testing and a direct activation while the chart is pending.
    await facet.click({ force: true });
    await facet.evaluate((button) => button.click());
    await click("run");
    await done();
    assert.match(await el("#workspace").textContent(), /930:0/);
    assert.equal(new URL(page.url()).searchParams.get("query"), "incident");
    assert.equal(await el("#pills").textContent(), "");
    await click("save");
    assert.equal(await el("#dialog pre").textContent(), "incident");
    await click("dismiss");
  } finally {
    release();
    await page.unroute(path);
  }
  const before = requests.length;
  await click("refresh");
  await done();
  assert.ok(requests.slice(before).some(([name]) => name === "hits"));
  for (const [name, account, body] of requests) {
    assert.notEqual(name, "query");
    assert.doesNotMatch(body, /only931/);
    assert.equal(account, "930");
  }
});

test("a range error retires Overview cards, clipboard and downloads before a rewrite", async (t) => {
  for (const accountid of ["932", "933"]) {
    const response = await fetch(base + "insert/jsonline?_stream_fields=service", {
      method: "POST",
      headers: { accountid },
      body: JSON.stringify({ service: "only" + accountid, _msg: "test" }),
    });
    assert.ok(response.ok);
  }
  const { page, el, click, done, query } = await open(t, "?tenant=932:0&view=overview");
  await el("[data-card=top] .overview-bar").waitFor();
  assert.match(await el("#rows").textContent(), /only932/);
  await page.evaluate(() => {
    Object.defineProperty(navigator, "clipboard", {
      value: { writeText: async (text) => (window.copied = text) },
    });
  });
  await click("copy-overview");
  assert.match(await page.evaluate(() => window.copied), /only932/);
  await page.evaluate(() => {
    window.copied = null;
    const write = navigator.clipboard.writeText;
    navigator.clipboard.writeText = () => {
      navigator.clipboard.writeText = write;
      return new Promise((_, reject) => (window.denyCopy = reject));
    };
    document.execCommand = () => false;
  });
  await click("copy-overview");
  let release;
  const held = new Promise((resolve) => (release = resolve));
  const path = "**/select/logsql/query_time_range";
  await page.route(path, async (route) => {
    await held;
    await route.fulfill({
      status: 400,
      headers: { accountid: "933", projectid: "0" },
      body: "invalid range selector",
    });
  });
  const started = page.waitForRequest(path);
  await el("#query").fill("_time:5m level:(");
  await el("#query").press("Control+Enter");
  await started;
  try {
    assert.ok(await el("[data-action=export]").isDisabled());
    assert.doesNotMatch(await el("#explorer").textContent(), /only932/);
  } finally {
    release();
  }
  await done();
  assert.match(await el("#notice").textContent(), /invalid range selector/);
  assert.match(await el("#workspace").textContent(), /933:0/);
  await page.evaluate(() => window.denyCopy(Error("permission denied")));
  assert.ok(await el("#dialog").isHidden(), "no stale manual copy prompt");
  await click("settings");
  await click("save-settings");
  assert.doesNotMatch(await el("#explorer").textContent(), /only932/);
  assert.ok(await el("[data-action=export]").isDisabled());
  assert.equal(
    await page.locator("[data-action=copy-overview], [data-action=save-overview]").count(),
    0,
  );
  assert.equal(await page.evaluate(() => window.copied), null);
  await query("*");
  await click("copy-overview");
  const copy = await page.evaluate(() => window.copied);
  assert.match(copy, /only933/);
  assert.doesNotMatch(copy, /only932/);
  await click("export");
  const file = page.waitForEvent("download");
  await click("save-overview");
  const report = await readFile(await (await file).path(), "utf8");
  assert.match(report, /only933/);
  assert.doesNotMatch(report, /only932/);
});

test("reloading under a pin preserves both the underlying selection and explicit shared links", async (t) => {
  const { page, el, click, done, query } = await open(t);
  await click("workspace");
  await el("#account-input").fill("934");
  await click("apply-tenant");
  await done();
  const path = "**/api/workspace";
  const pin = () =>
    page.route(path, async (route) => {
      const response = await route.fetch();
      await route.fulfill({
        response,
        json: { ...(await response.json()), tenant: { account_id: 935, project_id: 0 } },
      });
    });
  const check = async (account) => {
    const rows = page.waitForRequest("**/select/logsql/query");
    await click("connection");
    await click("refresh-status");
    assert.equal((await rows).headers().accountid, account);
    await done();
    assert.match(await el("#workspace").textContent(), new RegExp(account + ":0"));
    assert.equal(new URL(page.url()).searchParams.get("tenant"), account + ":0");
  };
  for (const underlying of ["934", "936"]) {
    await pin();
    if (underlying === "934") await check("935");
    else {
      await page.goto(base + "select/vmui/?tenant=936:0");
      await done();
    }
    assert.equal((await copiedLink(page, click)).searchParams.get("tenant"), "935:0");
    await page.reload();
    await done();
    assert.match(await el("#workspace").textContent(), /935:0/);
    await page.unroute(path);
    await check(underlying);
    assert.equal(
      await page.evaluate(() => JSON.parse(localStorage.getItem("open-vlogs.tenant"))),
      "934:0",
    );
  }
  // A pin can also disappear while the tab is being reloaded. Never replay
  // the pinned search in the underlying workspace.
  await pin();
  await check("935");
  await query("only935");
  await page.unroute(path);
  const rows = page.waitForRequest("**/select/logsql/query");
  await page.reload();
  const req = await rows;
  assert.equal(req.headers().accountid, "936");
  assert.equal(new URLSearchParams(req.postData()).get("query"), "*");
  await done();
});

test("two open tabs merge saved searches and history and delete by scope and query", async (t) => {
  const { page, el, click, query } = await open(t, "?tenant=937:0");
  const second = await page.context().newPage();
  second.setDefaultTimeout(6500);
  const errors = [];
  second.on("pageerror", (e) => errors.push(e.message));
  const ready = () => second.locator('#run[aria-label="Run query"]').waitFor();
  await second.goto(page.url());
  await ready();
  const submit = async (text) => {
    await second.locator("#query").fill(text);
    await second.locator("#query").press("Control+Enter");
    await ready();
  };
  const saveAs = async (tab, name) => {
    await tab.locator("[data-action=save]").click();
    await tab.locator("#saved-name").fill(name);
    await tab.locator("[data-action=confirm-save]").click();
  };
  await query("first937");
  await submit("second937");
  await second.route("**/select/logsql/*", (route) =>
    route.continue({ headers: { ...route.request().headers(), accountid: "938" } }),
  );
  await submit("same");
  await query("same");
  await saveAs(page, "Original");
  await saveAs(second, "Rewritten");
  await el("[data-nav=saved]").click();
  await page.reload();
  await el("#other h1").waitFor();
  assert.match(await el("#other").textContent(), /Original/);
  assert.doesNotMatch(await el("#other").textContent(), /Rewritten/);
  await submit("later938");
  await saveAs(second, "Later");
  await click("delete-saved");
  await el("#other .empty").waitFor();
  await submit("last938");
  await saveAs(second, "Last");
  const stored = await page.evaluate(() => {
    const get = (key) => JSON.parse(localStorage.getItem("open-vlogs." + key));
    return [get("saved").map((x) => [x.scope, x.name]), get("history.937:0").map((x) => x.q)];
  });
  assert.deepEqual(stored, [
    [
      ["938:0", "Last"],
      ["938:0", "Later"],
      ["938:0", "Rewritten"],
    ],
    ["same", "second937", "first937"],
  ]);
  assert.deepEqual(errors, []);
});

test("live tail commits validated error headers and preserves the syntax diagnostic", async (t) => {
  const { page, el, click } = await open(t, "?tenant=939:0");
  await page.route("**/select/logsql/tail", (route) =>
    route.fulfill({
      status: 400,
      headers: { accountid: "940", projectid: "7" },
      json: { error: "syntax error in level:(" },
    }),
  );
  await el("#query").fill("level:(");
  await click("live");
  await el('#live[aria-pressed="false"]').waitFor();
  assert.equal(await el("#notice").textContent(), "syntax error in level:(");
  assert.match(await el("#workspace").textContent(), /940:7/);
  assert.equal(new URL(page.url()).searchParams.get("tenant"), "940:7");
  assert.equal(
    await page.evaluate(() => JSON.parse(localStorage.getItem("open-vlogs.tenant"))),
    "940:7",
  );
  assert.deepEqual(await scopeWrites(page), ["open-vlogs.tenant"]);
  const rows = page.waitForRequest("**/select/logsql/query");
  await click("refresh");
  const req = await rows;
  assert.deepEqual([req.headers().accountid, req.headers().projectid], ["940", "7"]);
});
