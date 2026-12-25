import { defineConfig, devices } from "@playwright/test";

// Each test starts its own scripts/console_demo.py (see e2e/console.ts), which serves the committed
// build: run `npm run build` first after a change in src. PYTHON says which Python has PatternStudio.
export default defineConfig({
  testDir: "e2e",
  timeout: 60_000,
  expect: { timeout: 10_000 },
  fullyParallel: true,
  workers: process.env.CI ? 2 : 4,
  forbidOnly: !!process.env.CI,
  reporter: process.env.CI ? [["github"], ["list"], ["html", { open: "never" }]] : "list",
  use: { locale: "en-GB", trace: "retain-on-failure" },
  // WebKit stands in for Safari
  projects: [
    { name: "chromium", use: { ...devices["Desktop Chrome"] } },
    { name: "firefox", use: { ...devices["Desktop Firefox"] } },
    { name: "webkit", use: { ...devices["Desktop Safari"] } },
  ],
});
