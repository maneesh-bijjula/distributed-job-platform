// Run against a fresh demo in CI. Use isolated browser contexts and only synthetic input.
const { chromium, expect } = require("@playwright/test");
const assert = require("node:assert/strict");

async function check(browser, width) {
  const page = await browser.newPage({ viewport: { width, height: 850 } });
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.name));
  const id = (name) => page.locator("#" + name);
  const verify = expect.configure({ timeout: 30000 });
  await page.goto(process.argv[2] || "http://localhost:10000");
  await verify(id("submit")).toBeEnabled();
  await id("payload").fill("   ");
  await verify(id("submit")).toBeDisabled();
  await id("payload").fill("A short sample");
  await id("submit").click();
  await verify(id("result")).toContainText('"wordCount": 3');
  await verify(id("events").locator("li")).toHaveCount(3);

  await page.getByText("Uppercase", { exact: true }).first().click();
  await id("delay").selectOption("60");
  await id("submit").click();
  await verify(id("status")).toHaveText("Queued");
  await id("action").click();
  await verify(id("status")).toHaveText("Cancelled");
  await id("action").click();
  await verify(id("result")).toContainText("A SHORT SAMPLE");

  // A slow detail fetch must not swallow a history click after reload.
  await page.route("**/jobs/*", async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 400));
    await route.continue();
  });
  await page.reload();
  const rows = page.locator(".row");
  await verify(rows).toHaveCount(3);
  await rows.last().click();
  await verify(id("result")).toContainText('"wordCount": 3');
  await verify(rows.last()).toHaveAttribute("aria-current", "true");
  assert.ok(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  );
  assert.deepEqual(errors, []);
  await page.close();
  console.log(
    "Passed submission, cancellation, retry, history and layout at",
    width,
  );
}

async function main() {
  const browser = await chromium.launch({ channel: "chrome" });
  try {
    for (const width of [1320, 390]) await check(browser, width);
  } finally {
    await browser.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
