import type { APIRequestContext, Response } from "@playwright/test";
import { expect, open, test } from "./console";

// Two instances over one config topic, behind one address that changes sides every 3 s and then
// ends the alert streams of the side that it leaves (see scripts/console_demo.py --replicated).
test.use({ options: ["--replicated"] });

const INSTANCE = "patternstudio-demo-instance";
const ALERTS = 50;
const RULE = "/v2/rules/oven-too-hot";
const to = (method: string, path: string) => (r: Response) =>
  r.request().method() === method && new URL(r.url()).pathname === path;

async function instanceNow(client: APIRequestContext): Promise<string> {
  return (await client.get("/v2/health")).headers()[INSTANCE]!;
}

test("follows the alerts on both instances: none missing, none twice", async ({ page, demo, client }) => {
  test.setTimeout(90_000);
  const streams: string[] = [];
  page.on("response", (response) => {
    if (new URL(response.url()).pathname === "/v2/alerts/stream") streams.push(response.headers()[INSTANCE]!);
  });
  await open(page, demo, "/alerts");
  await expect(page.getByText("Live", { exact: true })).toBeVisible();

  // over about 10 s, so that the address changes sides while they come
  for (let i = 0; i < ALERTS; i++) {
    const sent = await client.post("/v2/events/logins", { data: { user: `user-${i}`, status: "failure" } });
    expect(sent.status()).toBe(202);
    if (i % 5 === 4) await page.waitForTimeout(1000);
  }

  const keys = page.locator(".alerts .alert-key");
  await expect(keys).toHaveCount(ALERTS, { timeout: 30_000 });
  const shown = (await keys.allTextContents()).map((text) => text.replace(/^For /, ""));
  expect(new Set(shown).size).toBe(ALERTS);
  expect(shown.toSorted()).toEqual(Array.from({ length: ALERTS }, (_, i) => `user-${i}`).toSorted());
  // the stream went on on the other instance
  expect(new Set(streams)).toEqual(new Set(["a", "b"]));
  await page.waitForTimeout(1500); // nothing more comes
  await expect(keys).toHaveCount(ALERTS);
  // the page hides repeats: the frames that the streams sent show them
  const { alerts } = (await (await client.get("/demo/alert-frames")).json()) as { alerts: string[] };
  expect(alerts).toHaveLength(ALERTS);
  expect(new Set(alerts).size).toBe(ALERTS);
});

test("a rule saved on one instance is shown after the reload on the other", async ({ page, demo, client }) => {
  await open(page, demo, "/rules/oven-too-hot");
  await page.getByLabel("Name", { exact: true }).fill("Saved on one side");
  const [saved] = await Promise.all([
    page.waitForResponse(to("PUT", RULE)),
    page.getByRole("button", { name: "Save and activate" }).click(),
  ]);
  await expect(page.getByText("Saved as version 2.")).toBeVisible();
  const side = saved.headers()[INSTANCE]!;
  const position = Number(saved.headers()["patternstudio-config-position"]);
  expect(position).toBeGreaterThan(0);

  // reload as soon as the address is on the other side; once more if it changed again meanwhile
  let read: Response | null = null;
  for (let attempt = 0; attempt < 3 && read === null; attempt++) {
    await expect.poll(() => instanceNow(client), { timeout: 10_000, intervals: [100] }).not.toBe(side);
    const [answer] = await Promise.all([
      page.waitForResponse(to("GET", RULE)),
      page.reload(),
    ]);
    if (answer.headers()[INSTANCE] !== side) read = answer;
  }
  expect(read, "a read on the other instance").not.toBeNull();
  // the console sends the position of its change, also after the reload
  expect(Number(await read!.request().headerValue("PatternStudio-Config-Position"))).toBeGreaterThanOrEqual(position);
  await expect(page.getByLabel("Name", { exact: true })).toHaveValue("Saved on one side");
});
