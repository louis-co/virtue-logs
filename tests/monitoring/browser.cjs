// Run through verify.py. Restrict the browser to the ephemeral Grafana process.
const assert = require("node:assert/strict");
const { chromium } = require("playwright");

async function run() {
  const url = new URL(process.argv[2]);
  const store = process.argv[3];
  assert.equal(url.protocol, "http:");
  assert.equal(url.hostname, "127.0.0.1");
  assert.match(store, /^127\.0\.0\.1:\d+$/);
  const browser = await chromium.launch({
    executablePath: process.env.CHROMIUM_EXECUTABLE || undefined,
    args: ["--disable-background-networking"],
  });
  try {
    const page = await browser.newPage({
      viewport: { width: 1500, height: 1100 },
      serviceWorkers: "block",
    });
    page.setDefaultTimeout(15000);
    await page.route("**/*", (route) =>
      new URL(route.request().url()).origin === url.origin
        ? route.continue()
        : route.abort(),
    );
    const errors = [];
    page.on("response", (response) => {
      if (response.url().includes("/api/ds/query") && !response.ok())
        errors.push(response.status());
    });
    const exact = (text) => page.getByText(text, { exact: true }).first();
    await page.goto(url.href, { waitUntil: "domcontentloaded" });
    await exact("100").waitFor();
    await exact("Up").waitFor();
    // A new scrape target can be younger than Grafana's first range step.
    await exact("Rows accepted by protocol").waitFor();
    if (process.argv.includes("--warm")) await exact("jsonline").waitFor();
    const first = await page.locator("body").innerText();
    assert.match(first, /Scrape health\s+Up/);
    assert.match(first, /Rows stored\s+100\b/);
    assert.match(first, /Instance\s+All/);
    await exact("All").click();
    const option = page.getByRole("option", { name: store, exact: true });
    await option.waitFor();
    const [filtered] = await Promise.all([
      page.waitForResponse((response) => {
        if (!response.url().includes("/api/ds/query")) return false;
        return response
          .request()
          .postDataJSON()
          .queries.some(
            (q) =>
              q.expr?.includes("vl_storage_rows") &&
              q.expr.replaceAll("\\", "").includes(store),
          );
      }),
      (async () => {
        await option.click();
        // Click the backdrop over a distant panel to commit the selection.
        // Waiting for that panel to receive events would keep the menu open.
        await exact("Read-only nodes").click({ force: true });
      })(),
    ]);
    const reply = await filtered.json();
    assert.equal(new URL(page.url()).searchParams.get("var-instance"), store);
    assert.ok(
      Object.values(reply.results).some((r) =>
        r.frames?.some((f) => f.data.values.at(-1).includes(100)),
      ),
    );
    await exact("100").waitFor();
    await exact("Routers and log rules · optional").click();
    await exact("Log rule health").waitFor();
    assert.deepEqual(errors, []);
    console.log(
      "Browser displayed 100 stored rows, filtered the storage instance and expanded the optional section.",
    );
  } finally {
    await browser.close();
  }
}

run().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
