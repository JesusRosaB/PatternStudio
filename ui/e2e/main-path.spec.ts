import type { Page } from "@playwright/test";
import { expect, open, test, TOKEN } from "./console";

const SENTENCE = "Three failed logins of the same user in one minute";

test("from a sentence to an alert", async ({ page, demo, client }) => {
  await page.goto(`${demo.origin}/ui/`);
  const dialog = page.getByRole("dialog", { name: "Connect to PatternStudio" });
  await dialog.getByLabel("API token").fill("not-the-token");
  await dialog.getByRole("button", { name: "Connect" }).click();
  await expect(dialog.getByText("The server does not accept this token.")).toBeVisible();
  await dialog.getByLabel("API token").fill(TOKEN);
  await dialog.getByRole("button", { name: "Connect" }).click();
  await expect(dialog).toBeHidden();
  const kept = await page.evaluate(() => [JSON.stringify(sessionStorage), JSON.stringify(localStorage)]);
  expect(kept[0]).toContain(TOKEN);
  expect(kept[1]).not.toContain(TOKEN);
  await expect(page.getByRole("list", { name: "Rules" }).getByRole("listitem")).toHaveCount(2);

  // generate
  await page.getByRole("link", { name: "New rule" }).click();
  await page.getByRole("textbox", { name: "What do you want to detect?" }).fill(SENTENCE);
  await page.getByRole("button", { name: "Generate" }).click();
  await expect(page.getByText("Here is your rule.")).toBeVisible();
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Three failed logins");
  await expect(page.getByText("Valid", { exact: true })).toBeVisible();

  // refine
  await page.getByRole("textbox", { name: "What should change?" }).fill("Make the time limit 5 minutes");
  await page.getByRole("button", { name: "Change", exact: true }).click();
  await expect(page.getByText("The rule is changed.")).toBeVisible();

  // save
  await page.getByRole("button", { name: "Save and activate" }).click();
  await expect(page.getByText("Saved as version 1. The rule is active.")).toBeVisible();
  await expect(page).toHaveURL(/#\/rules\/failed-logins$/);
  const { rule } = await (await client.get("/v2/rules/failed-logins")).json();
  expect(rule.pattern.within_ms).toBe(300_000);

  // try it
  await page.locator("main").getByRole("link", { name: "Test" }).click();
  await page.getByRole("button", { name: "Load an example" }).click();
  await page.getByRole("button", { name: "Run the test" }).click();
  await expect(page.getByText("The rule raises 1 alert with these events.")).toBeVisible();
  const before = await (await client.get("/v2/alerts")).json();
  expect(before.alerts).toEqual([]); // a test leaves nothing on the server

  // send the events, and see the alert arrive without a reload
  await page.getByRole("button", { name: "Send live…" }).click();
  await page.getByRole("dialog").getByRole("button", { name: "Send live" }).click();
  await expect(page.getByText("Accepted: 3.")).toBeVisible();
  await page.getByRole("link", { name: "See the alerts" }).click();
  const alerts = page.getByRole("list", { name: "Alerts" }).locator(":scope > li");
  await expect(alerts).toHaveCount(1);
  await expect(alerts.first()).toContainText("Three failed logins");
  await expect(page.getByText("Live", { exact: true })).toBeVisible();
  await client.post("/v2/events", {
    data: { stream: "logins", events: [1, 2, 3].map(() => ({ user: "eve", status: "failure" })) },
  });
  await expect(alerts).toHaveCount(2);
  await expect(alerts.first()).toContainText("eve");
});

/** Presses Tab until the control has the focus, as somebody without a mouse does. */
async function tabTo(page: Page, name: string | RegExp, key = "Tab"): Promise<void> {
  const seen: string[] = [];
  for (let i = 0; i < 120; i++) {
    await page.keyboard.press(key);
    const focused = page.locator(":focus");
    if ((await focused.count()) === 0) continue; // the browser's own controls
    const label = await focused.evaluate((element) => {
      const { labels } = element as HTMLInputElement;
      return (element.getAttribute("aria-label") ?? labels?.[0]?.textContent ?? element.textContent ?? "").trim();
    });
    if (typeof name === "string" ? label === name : name.test(label)) {
      const visible = await focused.evaluate((element) => {
        const { outlineStyle, boxShadow } = getComputedStyle(element);
        return element.matches(":focus-visible") && (outlineStyle !== "none" || boxShadow !== "none");
      });
      expect(visible, `the focus on “${label}” can be seen`).toBe(true);
      return;
    }
    seen.push(label.slice(0, 40));
  }
  throw new Error(`Tab does not reach ${name}; it goes through: ${seen.join(" | ")}`);
}

/** WebKit's Tab passes over links, as Safari's does unless "Press Tab to highlight each item" is
 * on. This does what that setting does. Other browsers are left as they are. */
async function tabReachesLinks(page: Page): Promise<void> {
  await page.addInitScript(() => {
    const mark = () => {
      for (const link of document.querySelectorAll("a[href]:not([tabindex])")) link.setAttribute("tabindex", "0");
    };
    new MutationObserver(mark).observe(document, { childList: true, subtree: true });
  });
}

test("the same with the keyboard only", async ({ page, demo, browserName }) => {
  if (browserName === "webkit") await tabReachesLinks(page);
  const { keyboard } = page;
  await page.goto(`${demo.origin}/ui/`);
  await expect(page.getByRole("dialog").getByLabel("API token")).toBeFocused();
  await keyboard.type(TOKEN);
  await keyboard.press("Enter");
  await expect(page.getByRole("dialog")).toBeHidden();
  await expect(page.getByRole("link", { name: "New rule" })).toBeVisible();

  await tabTo(page, "New rule");
  await keyboard.press("Enter");
  await expect(page.getByRole("textbox", { name: "What do you want to detect?" })).toBeVisible();
  await tabTo(page, "What do you want to detect?");
  await keyboard.type(SENTENCE);
  await keyboard.press("Enter");
  await expect(page.getByText("Here is your rule.")).toBeVisible();
  await expect(page.getByRole("textbox", { name: "What should change?" })).toBeFocused();
  await keyboard.type("Make it critical");
  await keyboard.press("Enter");
  await expect(page.getByText("The rule is changed.")).toBeVisible();

  await tabTo(page, "Save and activate", "Shift+Tab");
  await keyboard.press("Enter");
  await expect(page.getByText("Saved as version 1.")).toBeVisible();
  await expect(page.locator(":focus")).toHaveText("Save and activate");

  await tabTo(page, "Test", "Shift+Tab");
  await keyboard.press("Enter");
  await expect(page.getByRole("button", { name: "Run the test" })).toBeVisible();
  await tabTo(page, "Load an example");
  await keyboard.press("Enter");
  await tabTo(page, "Run the test");
  await keyboard.press("Enter");
  await expect(page.getByText("The rule raises 1 alert with these events.")).toBeVisible();

  await tabTo(page, "Send live…");
  await keyboard.press("Enter");
  await expect(page.getByRole("dialog")).toBeVisible();
  await tabTo(page, "Send live");
  await keyboard.press("Enter");
  await expect(page.getByText("Accepted: 3.")).toBeVisible();
  await tabTo(page, "See the alerts");
  await keyboard.press("Enter");
  const alert = page.getByRole("list", { name: "Alerts" }).locator(":scope > li");
  await expect(alert).toHaveCount(1);
  await tabTo(page, /Three failed logins/);
  await keyboard.press("Enter");
  await expect(alert.getByRole("link", { name: "Open the rule" })).toBeVisible();
});

test("a rule that joins two streams", async ({ page, demo }) => {
  await open(page, demo, "/rules/new");
  await page.getByRole("button", { name: /^Order and its payment/ }).click();
  await page.locator("main").getByRole("link", { name: "Test" }).click();
  await page.getByRole("button", { name: "Load an example" }).click();
  await page.getByRole("button", { name: "Run the test" }).click();
  await expect(page.getByText("The rule raises 1 alert with these events.")).toBeVisible();
});
