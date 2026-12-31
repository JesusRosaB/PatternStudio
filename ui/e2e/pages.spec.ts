import { expect, open, test } from "./console";

test("the console in Spanish, with the messages of the server", async ({ page, demo }) => {
  await open(page, demo);
  await page.getByRole("button", { name: "Español" }).click();
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Reglas");
  await expect(page.locator("html")).toHaveAttribute("lang", "es");
  await page.reload();
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Reglas");

  // what is wrong with a rule is said by the server
  await page.goto(`${demo.origin}/ui/#/rules/order-without-payment`);
  const asked: string[] = [];
  page.on("request", (r) => {
    if (r.url().endsWith("/v2/rules/validate")) asked.push(r.headers()["accept-language"] ?? "");
  });
  await page.getByRole("radio", { name: "JSON" }).check({ force: true });
  const json = page.getByRole("textbox", { name: "La regla en JSON" });
  await json.fill((await json.inputValue()).replace(/"severity": "info"/, '"severity": "huge"'));
  await expect.poll(() => asked.at(-1)).toMatch(/^es/);
  await expect(page.getByText("Debe ser 'info', 'warning' o 'critical'.")).toBeVisible();

  await page.getByRole("button", { name: "English" }).click();
  await expect(page.locator("html")).toHaveAttribute("lang", "en");
});

test.describe("without an AI provider", () => {
  test.use({ options: ["--no-ai"], allowed: async ({}, use) => use([/Failed to load resource: .* 503 /]) });

  test("the page says how to set one up, and templates work", async ({ page, demo }) => {
    await open(page, demo, "/rules/new");
    await page.getByRole("textbox", { name: "What do you want to detect?" }).fill("a hot oven");
    await page.getByRole("button", { name: "Generate" }).click();
    await expect(page.getByText("This server has no AI service.")).toBeVisible();
    await page.getByRole("button", { name: /^High temperature/ }).click();
    await expect(page.getByText("Valid", { exact: true })).toBeVisible();
  });
});

// a narrow laptop screen, and a common one at 200% zoom
for (const width of [1024, 640]) {
  test(`every page fits in ${width} pixels`, async ({ page, demo }) => {
    await page.setViewportSize({ width, height: 700 });
    await open(page, demo);
    const pages = {
      "/rules": "Rules",
      "/rules/new": "New rule",
      "/rules/oven-too-hot": "Oven too hot",
      "/test": "Test",
      "/alerts": "Alerts",
      "/settings": "Settings",
    };
    for (const [route, title] of Object.entries(pages)) {
      await page.goto(`${demo.origin}/ui/#${route}`);
      await expect(page.getByRole("heading", { level: 1 })).toHaveText(title);
      await expect(page.locator("main .loading")).toHaveCount(0);
      const wider = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
      expect(wider, route).toBeLessThanOrEqual(0);
    }
  });
}
