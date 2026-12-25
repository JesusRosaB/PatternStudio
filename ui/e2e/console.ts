import { type ChildProcess, spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:net";
import path from "node:path";
import { type APIRequestContext, test as base, expect, type Page } from "@playwright/test";

export { expect };

export const TOKEN = "demo-token";
const ROOT = path.resolve(import.meta.dirname, "../..");

async function freePort(): Promise<number> {
  const probe = createServer().listen(0, "127.0.0.1");
  await once(probe, "listening");
  const { port } = probe.address() as { port: number };
  probe.close();
  await once(probe, "close");
  return port;
}

/** `scripts/console_demo.py` on its own port, with nothing left from other tests. */
class Demo {
  #child: ChildProcess | null = null;
  constructor(readonly port: number) {}

  get origin(): string {
    return `http://127.0.0.1:${this.port}`;
  }

  async start(...options: string[]): Promise<void> {
    const args = ["scripts/console_demo.py", "--port", String(this.port), ...options];
    let failed = null as string | null;
    const child = spawn(process.env.PYTHON ?? "python", args, {
      cwd: ROOT,
      env: { ...process.env, PYTHONPATH: ROOT }, // this tree, also if another one is installed
      stdio: ["ignore", "ignore", "inherit"],
    });
    child.once("error", (cause) => (failed = String(cause)));
    child.once("exit", (code) => (failed = `it ended with ${code}`));
    this.#child = child;
    await expect(async () => {
      if (failed === null) expect((await fetch(`${this.origin}/ui/`)).status).toBe(200);
    }, "the demo server starts").toPass({ timeout: 30_000 });
    if (failed !== null) throw new Error(`The demo server does not start: ${failed}`);
  }

  async stop(): Promise<void> {
    const child = this.#child;
    this.#child = null;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    child.kill("SIGKILL");
    await once(child, "exit");
  }
}

interface Fixtures {
  options: string[];
  demo: Demo;
  /** What the browser may complain about in this test, besides the 401 that asks for the token. */
  allowed: RegExp[];
  /** The API, as another client of the same server. */
  client: APIRequestContext;
}

export const test = base.extend<Fixtures>({
  options: [[], { option: true }],
  allowed: async ({}, use) => use([]),

  demo: async ({ options }, use) => {
    const demo = new Demo(await freePort());
    await demo.start(...options);
    await use(demo);
    await demo.stop();
  },

  client: async ({ demo, playwright }, use) => {
    const client = await playwright.request.newContext({
      baseURL: demo.origin,
      extraHTTPHeaders: { Authorization: `Bearer ${TOKEN}` },
    });
    await use(client);
    await client.dispose();
  },

  // In every test: nothing leaves the server's origin, the token is in no address, and the browser
  // has nothing to complain about (it reports violations of the CSP as errors too).
  page: async ({ page, demo, allowed }, use) => {
    const problems: string[] = [];
    page.context().on("request", (request) => {
      const url = new URL(request.url());
      if (url.protocol === "data:" || url.protocol === "blob:") return;
      if (url.origin !== demo.origin) problems.push(`a request to ${url.origin}`);
      if (url.href.includes(TOKEN)) problems.push(`the token is in ${url.pathname}`);
    });
    page.on("pageerror", (error) => problems.push(`error: ${error.stack ?? error.message}`));
    page.on("console", (message) => {
      if (message.type() !== "error" && message.type() !== "warning") return;
      const text = message.text();
      const known = [/Failed to load resource: .* 401 /, ...allowed];
      if (!known.some((pattern) => pattern.test(text))) problems.push(`${message.type()}: ${text}`);
      if (text.includes(TOKEN)) problems.push("the token is in the browser's console");
    });
    await use(page);
    expect(problems).toEqual([]);
  },
});

/** Opens a page of the console in a tab that has the token already. */
export async function open(page: Page, demo: Demo, route = "/rules"): Promise<void> {
  await page.goto(`${demo.origin}/ui/#${route}`);
  await connect(page);
}

export async function connect(page: Page): Promise<void> {
  const dialog = page.getByRole("dialog");
  await dialog.locator("input").first().fill(TOKEN);
  await page.keyboard.press("Enter");
  await expect(dialog).toBeHidden();
}
