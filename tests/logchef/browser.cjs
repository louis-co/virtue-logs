// Run via verify.py against the temporary local Logchef instance.
const { chromium } = require("playwright");
const { readFileSync } = require("node:fs");
const assert = require("node:assert/strict");

async function check() {
  const base = new URL(process.argv[2]);
  assert.equal(base.protocol, "http:");
  assert.equal(base.hostname, "127.0.0.1");
  const browser = await chromium.launch({
    executablePath: process.env.CHROMIUM_EXECUTABLE || undefined,
    args: ["--disable-background-networking"],
  });
  try {
    const page = await browser.newPage({
      viewport: { width: 1550, height: 1000 },
      serviceWorkers: "block",
    });
    page.setDefaultTimeout(9000);
    await page.route("**/*", (route) =>
      new URL(route.request().url()).origin === base.origin ? route.continue() : route.abort(),
    );
    const text = (value) => page.getByText(value, { exact: true }).first();
    const response = (path) =>
      page.waitForResponse(
        (r) => new URL(r.url()).pathname.endsWith(path) && r.request().method() === "POST",
      );
    await page.goto(base.href);
    await page.locator("input[type=email]").fill("operator@example.invalid");
    const password = page.locator("input[type=password]");
    await password.fill(readFileSync(0, "utf8"));
    const [initial] = await Promise.all([response("/logchefql/query"), password.press("Enter")]);
    const logs = (await initial.json()).data.logs;
    assert.equal(logs.length, 5);
    assert.ok(logs.every((row) => row.env === "prod" && row.service === "checkout"));
    await text("receipt sent").waitFor();
    await text("payment timed out").waitFor();
    const rendered = await page.locator("body").innerText();
    assert.match(rendered, /Showing 1–5 of 5 rows/);
    assert.doesNotMatch(rendered, /excluded-|catalog_only|dev_only|foreign_only|development control/);

    // Use the real explorer editor. A native aggregation should keep its
    // result columns and present two groups without a timestamp column.
    const [translated] = await Promise.all([response("/logchefql/translate"), text("LogsQL").click()]);
    assert.equal(translated.status(), 200);
    const editor = page.locator(".view-lines").first();
    await editor.getByText("*", { exact: true }).first().waitFor();
    await editor.click();
    await page.keyboard.press("ControlOrMeta+A");
    await page.keyboard.insertText("* | stats by (region) count() as events | sort by (events desc)");
    await editor.getByText("events", { exact: true }).first().waitFor();
    const [native] = await Promise.all([response("/logs/query"), text("Run").click()]);
    const groups = (await native.json()).data.data;
    assert.deepEqual(groups, [
      { region: "east", events: "3" },
      { region: "west", events: "2" },
    ]);
    // The default table keeps only the log columns that were visible before
    // aggregation. Select the newly projected fields to show both results.
    await page
      .getByRole("button", { name: /Columns/ })
      .first()
      .click();
    await text("Select All").click();
    await page.keyboard.press("Escape");
    await text("west").waitFor();
    await text("east").waitFor();
    await page.getByRole("button", { name: "JSON view" }).click();
    await page
      .getByText(/"region": "west"/)
      .first()
      .waitFor();

    // Alert preview is deliberately unsaved. No destination is created.
    await page.goto(new URL("/logs/alerts?team=1&source=1", base).href);
    await text("New Alert").click();
    await page.getByPlaceholder("High error rate alert").fill("Checkout preview");
    await page
      .getByPlaceholder('severity = "ERROR" and status_code >= 500')
      .fill('level="error" and service="checkout"');
    const [test] = await Promise.all([response("/alerts/test"), text("Test Query").click()]);
    const preview = (await test.json()).data;
    assert.equal(preview.value, 2);
    assert.equal(preview.threshold_met, true);
    console.log("Browser verified five scoped rows, two native groups and an unsaved alert preview.");
  } finally {
    await browser.close();
  }
}

check().catch((err) => {
  console.error(err.message);
  process.exitCode = 1;
});
