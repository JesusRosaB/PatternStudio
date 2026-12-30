import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, expect, test, vi } from "vitest";
import { api } from "./api/client";
import { App } from "./App";
import { openApp } from "./editor/test-app";
import { setLang } from "./i18n";
import { session } from "./state/session";
import { setTheme } from "./state/theme";
import { json, refused, stubServer } from "./test-server";

const HEALTH = { status: "ok", version: "2.0.0", limits: {} };
const server = (good: string) =>
  stubServer((c) => {
    if (c.path === "/v2/health") return json(HEALTH);
    return c.headers.get("Authorization") === `Bearer ${good}` ? json({ rules: [] }) : refused();
  });

beforeEach(() => {
  sessionStorage.clear();
  session.reset();
  setLang("en");
  setTheme("system");
  window.location.hash = "#/settings";
});

test("asks for the token, refuses a wrong one and connects with a good one", async () => {
  const user = userEvent.setup();
  const calls = server("good");
  render(<App />);
  const dialog = within(await screen.findByRole("dialog", { name: "Connect to PatternStudio" }));
  const input = dialog.getByLabelText("API token");
  expect(input).toHaveProperty("type", "password");

  await user.click(dialog.getByRole("button", { name: "Connect" }));
  expect(dialog.getByRole("alert").textContent).toBe("Enter a token.");
  const before = calls.length;
  await user.type(input, "two words{Enter}");
  expect(dialog.getByRole("alert").textContent).toContain("no spaces");
  expect(calls).toHaveLength(before);

  await user.clear(input);
  await user.type(input, "bad{Enter}");
  expect((await dialog.findByRole("alert")).textContent).toBe(
    "The server does not accept this token.",
  );
  expect(input.getAttribute("aria-invalid")).toBe("true");

  await user.clear(input);
  await user.type(input, "  good {Enter}");
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(document.activeElement?.tagName).toBe("MAIN");
  expect(screen.getAllByText("Connected").length).toBeGreaterThan(0);
  expect(calls.every((c) => !c.path.includes("good"))).toBe(true);
});

test("a closed dialog stays closed and the page offers it again", async () => {
  const user = userEvent.setup();
  const calls = server("good");
  render(<App />);
  await user.click(await screen.findByRole("button", { name: "Cancel" }));
  expect(screen.queryByRole("dialog")).toBeNull();
  const count = calls.length;
  await act(() => new Promise((r) => setTimeout(r, 50)));
  expect(calls).toHaveLength(count); // no request loop
  await user.click(screen.getAllByRole("button", { name: "Enter token" })[0]!);
  expect(screen.getByRole("dialog")).toBeTruthy();
});

test("a server without tokens needs no dialog", async () => {
  stubServer((c) => json(c.path === "/v2/health" ? HEALTH : { rules: [] }));
  render(<App />);
  expect(await screen.findByText("This server needs no token.")).toBeTruthy();
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(document.activeElement).toBe(document.body); // so Tab starts at the top
});

test("says that the server is gone and recovers", async () => {
  const user = userEvent.setup();
  let up = false;
  stubServer(() => (up ? json(HEALTH) : new TypeError("failed")));
  render(<App />);
  expect(await screen.findByText(/What you wrote stays in this page/)).toBeTruthy();
  up = true;
  await user.click(screen.getByRole("button", { name: "Try again" }));
  await waitFor(() => expect(screen.queryByText(/What you wrote stays/)).toBeNull());
  expect(await screen.findByText("2.0.0")).toBeTruthy(); // the page loaded its data again
  expect(await screen.findAllByText("Connected")).not.toHaveLength(0);
});

test("a check that fails is shown as such and repeated", async () => {
  vi.useFakeTimers();
  try {
    let status = 500;
    const calls = stubServer((c) =>
      c.path === "/v2/health" ? json(HEALTH) : json({ rules: [] }, status),
    );
    render(<App />);
    await act(() => vi.advanceTimersByTimeAsync(0));
    expect(screen.getAllByText("Server error").length).toBeGreaterThan(0);
    const count = calls.length;
    await act(() => vi.advanceTimersByTimeAsync(9_000));
    expect(calls).toHaveLength(count);
    status = 200;
    await act(() => vi.advanceTimersByTimeAsync(1_000));
    expect(screen.getAllByText("Connected").length).toBeGreaterThan(0);
    await act(() => vi.advanceTimersByTimeAsync(60_000));
    expect(calls).toHaveLength(count + 1);
  } finally {
    vi.useRealTimers();
  }
});

test("an instance that could not confirm its state says so, in both languages", async () => {
  vi.useFakeTimers({ toFake: ["Date"] });
  try {
    let stale = true;
    stubServer((c) => {
      const response = json(c.path === "/v2/health" ? HEALTH : { rules: [], next_after: null });
      if (stale && c.path.startsWith("/v2/rules")) response.headers.set("PatternStudio-Stale", "75");
      return response;
    });
    window.location.hash = "#/rules";
    render(<App />);
    const banner = await screen.findByText(/could not confirm its state with Kafka/);
    // the text of a live region does not change with each read, so it is not read out again
    expect(banner.textContent).not.toMatch(/\d/);
    act(() => setLang("es"));
    expect(await screen.findByText(/no ha podido confirmar su estado con Kafka/)).toBeTruthy();
    stale = false;
    act(() => setLang("en"));
    vi.advanceTimersByTime(10_000);
    await act(() => api.get("/v2/rules"));
    await waitFor(() => expect(screen.queryByText(/could not confirm/)).toBeNull());
  } finally {
    vi.useRealTimers();
  }
});

test("the side columns have names, to tell them apart", async () => {
  await openApp("#/rules/hot");
  expect(await screen.findByRole("complementary", { name: "What it does" })).toBeTruthy();
  expect(screen.getByRole("complementary", { name: "Sidebar" })).toBeTruthy();
  act(() => setLang("es"));
  expect(screen.getByRole("complementary", { name: "Qué hace" })).toBeTruthy();
  expect(screen.getByRole("complementary", { name: "Barra lateral" })).toBeTruthy();
});

test("switches language and theme", async () => {
  const user = userEvent.setup();
  document.head.innerHTML = '<meta name="color-scheme" content="light dark">';
  stubServer(() => json(HEALTH));
  render(<App />);
  await user.click(screen.getByRole("radio", { name: "Español" }));
  expect(screen.getByRole("heading", { level: 1 }).textContent).toBe("Ajustes");
  expect(document.documentElement.lang).toBe("es");
  await user.click(screen.getByRole("radio", { name: "Oscuro" }));
  const meta = document.querySelector<HTMLMetaElement>("meta[name=color-scheme]")!;
  expect(meta.content).toBe("dark");
  await user.click(screen.getByRole("radio", { name: "Sistema" }));
  expect(meta.content).toBe("light dark");
  expect(localStorage.getItem("ps.theme")).toBeNull();
});

test("shows the page of the address, with its text as text", async () => {
  stubServer(() => json(HEALTH));
  window.location.hash = "#/rules/%3Cimg%20src%3Dx%3E";
  const { container } = render(<App />);
  expect(screen.getByRole("heading", { level: 1 }).textContent).toBe("Rule <img src=x>");
  expect(container.querySelectorAll("img")).toHaveLength(1); // the logo
  expect(screen.getByRole("link", { name: "Rules" }).getAttribute("aria-current")).toBe("true");
  act(() => {
    window.location.hash = "#/alerts";
  });
  await screen.findByRole("heading", { level: 1, name: "Alerts" });
  expect(document.activeElement?.tagName).toBe("MAIN");
  expect(document.title).toBe("Alerts · PatternStudio");
});
