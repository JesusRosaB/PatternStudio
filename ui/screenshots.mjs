// Takes the pictures of the README: writes docs/images/*.png at 1440 x 900, light theme, in English, and the
// frames of the two animations, which scripts/readme_gifs.py turns into docs/images/*.gif.
//
//   1. Start the demo, and the demo with two instances, from the top of the repository:
//        python scripts/console_demo.py
//        python scripts/console_demo.py --replicated --port 8011
//   2. In ui/:  node screenshots.mjs
//   3. At the top:  python scripts/readme_gifs.py   (it needs Pillow: pip install pillow)
//
// It adds example rules and events to the first server, so do not point it at a real one (PATTERNSTUDIO_URL,
// default http://127.0.0.1:8010; PATTERNSTUDIO_REPLICATED_URL, default http://127.0.0.1:8011; the token is
// PATTERNSTUDIO_TOKEN, default demo-token). Start both demos again before each run. Rules that are there already
// are kept. Look at every picture before you commit it.
import { mkdir, rm } from "node:fs/promises";
import path from "node:path";
import { chromium } from "@playwright/test";

const URL_ = process.env.PATTERNSTUDIO_URL ?? "http://127.0.0.1:8010";
const REPLICATED = process.env.PATTERNSTUDIO_REPLICATED_URL ?? "http://127.0.0.1:8011";
const TOKEN = process.env.PATTERNSTUDIO_TOKEN ?? "demo-token";
const OUT = path.resolve(import.meta.dirname, "../docs/images");
const FRAMES = path.resolve(import.meta.dirname, "frames"); // not committed
// what the stand-in of the demo answers with its one rule; with a real model, any sentence
const SENTENCE =
  process.env.SENTENCE ?? "Three failed logins of the same user in one minute. The field status is failure";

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

async function post(route, body, base = URL_) {
  const response = await fetch(base + route, {
    method: "POST",
    headers: { Authorization: `Bearer ${TOKEN}`, "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (response.status === 409 && route === "/v2/rules") return; // the demo has it already
  if (!response.ok) throw new Error(`${route}: ${response.status} ${await response.text()}`);
}

/** Screenshots of the page every 200 ms or so, until stop(), for an animation. */
function record(page, name) {
  const dir = path.join(FRAMES, name);
  let running = true;
  const done = (async () => {
    await rm(dir, { recursive: true, force: true });
    await mkdir(dir, { recursive: true });
    for (let n = 0; running; n++) {
      const started = Date.now();
      const file = path.join(dir, `${String(n).padStart(4, "0")}-${started}.png`);
      await page.screenshot({ path: file, animations: "disabled", caret: "initial" });
      await new Promise((resolve) => setTimeout(resolve, Math.max(0, 200 - (Date.now() - started))));
    }
  })();
  return async () => {
    await page.waitForTimeout(1500); // the last picture stays a moment
    running = false;
    await done;
    console.log(`ui/frames/${name}/`);
  };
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

  // the animation: from a sentence to a saved rule and its test, in a smaller window
  await page.setViewportSize({ width: 1280, height: 760 });
  const stop = record(page, "first-rule");
  await page.waitForTimeout(800);
  await page.getByRole("textbox", { name: "What do you want to detect?" }).pressSequentially(SENTENCE, { delay: 12 });
  await page.getByRole("button", { name: "Generate" }).click();
  await page.getByText("Here is your rule.").waitFor();
  await page.getByText("Diagram", { exact: true }).click();
  await page.waitForTimeout(1500);
  await page.getByRole("button", { name: "Save and activate" }).click();
  await page.getByText("Saved as version 1.").waitFor();
  await page.waitForTimeout(800);
  await main.getByRole("link", { name: "Test" }).click();
  await page.getByRole("button", { name: "Load an example" }).click();
  await page.waitForTimeout(600);
  await page.getByRole("button", { name: "Run the test" }).click();
  await page.getByText("The rule raises 1 alert with these events.").waitFor();
  await stop();
  const removed = await fetch(`${URL_}/v2/rules/failed-logins`, {
    method: "DELETE",
    headers: { Authorization: `Bearer ${TOKEN}` },
  });
  if (removed.status !== 204) throw new Error(`DELETE failed-logins: ${removed.status}`);

  // the pictures, in the full window, of the same steps again
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.goto(`${URL_}/ui/#/rules/new`);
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

  // the second animation: alerts followed live on two instances behind one address, which changes sides
  // every 3 s and then ends the stream of the side that it leaves; the page goes on from the last cursor
  const other = await browser.newPage({ viewport: { width: 1280, height: 760 }, colorScheme: "light", locale: "en-GB" });
  await other.goto(`${REPLICATED}/ui/#/alerts`);
  const connect = other.getByRole("dialog");
  await connect.getByLabel("API token").fill(TOKEN);
  await connect.getByRole("button", { name: "Connect" }).click();
  await connect.waitFor({ state: "hidden" });
  await other.getByText("Live", { exact: true }).waitFor();
  await other.mouse.move(0, 0);
  const stopLive = record(other, "alerts-live");
  await other.waitForTimeout(1000);
  const users = ["ana", "bob", "carla", "dev-ops", "eve", "farid", "grace", "hugo", "iris", "jon"];
  for (const [i, user] of users.entries()) {
    await post("/v2/events/logins", { user, status: "failure", ip: `10.0.0.${i + 1}` }, REPLICATED);
    await other.waitForTimeout(900);
  }
  await other.getByRole("list", { name: "Alerts" }).locator(":scope > li").nth(users.length - 1).waitFor();
  await stopLive();
} finally {
  await browser.close();
}
