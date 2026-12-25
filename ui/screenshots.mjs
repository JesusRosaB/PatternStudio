// Takes the pictures of the README: writes docs/images/*.png at 1440 x 900, light theme, in English.
//
//   1. Start a server without rules, with an AI provider (see "Rules from natural language" in the README):
//        PATTERNSTUDIO_API_TOKENS=dev-token python -m patternstudio.api serve --embedded
//   2. In ui/:  PATTERNSTUDIO_TOKEN=dev-token node screenshots.mjs
//
// It adds example rules and events to that server, so do not point it at a real one (PATTERNSTUDIO_URL,
// default http://127.0.0.1:8000). The assistant answers a little differently each time: look at every
// picture before you commit it.
import { mkdir } from "node:fs/promises";
import path from "node:path";
import { chromium } from "@playwright/test";

const URL_ = process.env.PATTERNSTUDIO_URL ?? "http://127.0.0.1:8000";
const TOKEN = process.env.PATTERNSTUDIO_TOKEN;
if (!TOKEN) throw new Error("Set PATTERNSTUDIO_TOKEN to one of the server's tokens");
const OUT = path.resolve(import.meta.dirname, "../docs/images");
const SENTENCE =
  process.env.SENTENCE ??
  "Three failed logins of the same user and then a successful one, all in 5 minutes. The field status is failure or success";

const MINUTE = 60_000;
const cmp = (field, op, value) => ({ kind: "cmp", field, op, value });
const event = (stream, where, alias = null) => ({ kind: "event", stream, alias, where });

const RULES = [
  {
    id: "oven-too-hot",
    name: "Oven too hot",
    description: "The average temperature of the last five minutes is above 240 degrees.",
    severity: "critical",
    tags: ["plant"],
    partition_by: ["oven_id"],
    cooldown_ms: 10 * MINUTE,
    pattern: {
      kind: "window",
      stream: "ovens",
      window: { type: "sliding", size_ms: 5 * MINUTE },
      field: "temperature",
      agg: "avg",
      op: ">",
      value: 240,
    },
  },
  {
    id: "order-without-payment",
    name: "Order without payment",
    description: "Nobody pays the order in half an hour.",
    severity: "info",
    tags: ["shop"],
    partition_by: ["order_id"],
    pattern: {
      kind: "sequence",
      within_ms: 30 * MINUTE,
      steps: [
        { event: event("shop", cmp("type", "==", "order"), "order") },
        { event: event("shop", cmp("type", "==", "payment")), mode: "not" },
      ],
    },
  },
  {
    id: "card-in-two-countries",
    name: "Card used in two countries",
    description: "The same card pays in another country within ten minutes.",
    severity: "critical",
    tags: ["payments", "fraud"],
    partition_by: ["card"],
    pattern: {
      kind: "sequence",
      within_ms: 10 * MINUTE,
      steps: [
        { event: event("payments", cmp("amount", ">", 0), "first") },
        { event: event("payments", cmp("country", "!=", { ref: "first.country" }), "second") },
      ],
    },
  },
  {
    id: "pump-vibration",
    name: "Pump vibrates too much",
    description: "One reading above 7 mm/s while the pump runs.",
    severity: "warning",
    tags: ["plant"],
    partition_by: ["pump"],
    pattern: event("pumps", {
      kind: "and",
      items: [cmp("vibration", ">", 7), cmp("running", "==", true)],
    }),
  },
  {
    id: "many-returns",
    name: "Many returns in a day",
    description: "A customer returns more than five orders in a day.",
    severity: "info",
    enabled: false,
    tags: ["shop"],
    partition_by: ["customer"],
    pattern: {
      kind: "window",
      stream: "shop",
      where: cmp("type", "==", "return"),
      window: { type: "tumbling", size_ms: 1440 * MINUTE },
      field: "order_id",
      agg: "count",
      op: ">",
      value: 5,
    },
  },
];

const EVENTS = [
  ["ovens", [238, 243, 249].map((temperature) => ({ oven_id: "oven-3", temperature }))],
  ["pumps", [{ pump: "P-12", vibration: 8.4, running: true, line: "B" }]],
  [
    "payments",
    [
      { card: "card-0471", country: "ES", amount: 24.9, shop: "Bakery" },
      { card: "card-0471", country: "NO", amount: 310, shop: "Electronics" },
    ],
  ],
];

async function post(route, body) {
  const response = await fetch(URL_ + route, {
    method: "POST",
    headers: { Authorization: `Bearer ${TOKEN}`, "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!response.ok) throw new Error(`${route}: ${response.status} ${await response.text()}`);
}

for (const rule of RULES) await post("/v2/rules", { ir_version: 2, ...rule });
await mkdir(OUT, { recursive: true });

const browser = await chromium.launch();
try {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 900 },
    colorScheme: "light",
    locale: "en-GB",
  });
  page.setDefaultTimeout(90_000); // the assistant may need several tries
  const shot = async (name) => {
    await page.mouse.move(0, 0);
    await page.evaluate(() => document.activeElement?.blur());
    await page.screenshot({ path: path.join(OUT, `${name}.png`), animations: "disabled" });
    console.log(`docs/images/${name}.png`);
  };
  const main = page.locator("main");

  await page.goto(`${URL_}/ui/#/rules/new`);
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("API token").fill(TOKEN);
  await dialog.getByRole("button", { name: "Connect" }).click();
  await dialog.waitFor({ state: "hidden" });

  await page.getByRole("textbox", { name: "What do you want to detect?" }).fill(SENTENCE);
  await page.getByRole("button", { name: "Generate" }).click();
  await page.getByText("Here is your rule.").waitFor();
  await page.getByText("Valid", { exact: true }).waitFor();
  await page.getByText("Diagram", { exact: true }).click();
  await shot("editor");
  await page.getByText("Blocks", { exact: true }).click();
  await page.getByRole("heading", { name: "What to detect" }).evaluate((h) => {
    h.scrollIntoView();
    scrollBy(0, -80); // the bar with the name stays at the top
  });
  await shot("editor-blocks");
  await page.getByRole("button", { name: "Save and activate" }).click();
  await page.getByText("Saved as version 1.").waitFor();

  await main.getByRole("link", { name: "Test" }).click();
  await page.getByRole("button", { name: "Load an example" }).click();
  await page.getByRole("button", { name: "Run the test" }).click();
  await page.getByText("The rule raises 1 alert with these events.").waitFor();
  await shot("test");

  for (const [stream, events] of EVENTS) {
    await post("/v2/events", { stream, events });
    await page.waitForTimeout(3000); // so that the alerts do not all have the same time
  }
  await page.getByRole("button", { name: "Send live…" }).click();
  await dialog.getByRole("button", { name: "Send live" }).click();
  await page.getByRole("link", { name: "See the alerts" }).click();
  const alerts = page.getByRole("list", { name: "Alerts" }).locator(":scope > li");
  await alerts.nth(3).waitFor();
  await alerts.first().locator("summary").first().click();
  await alerts.first().getByRole("link", { name: "Open the rule" }).waitFor();
  await shot("alerts");

  await page.getByRole("link", { name: "Rules", exact: true }).click();
  await page.getByRole("list", { name: "Rules" }).getByRole("listitem").nth(5).waitFor();
  await shot("rules");
} finally {
  await browser.close();
}
