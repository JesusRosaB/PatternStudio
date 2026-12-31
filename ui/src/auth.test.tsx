/** The console and the scopes of its token (`GET /v2/whoami`): it hides what the token cannot do. */
import { screen, waitFor, within } from "@testing-library/react";
import { beforeEach, expect, test } from "vitest";
import { connect } from "./api/client";
import { freshTab, openApp, reply, RULE, type Routes, storedOut } from "./editor/test-app";
import { allows, session, type Scope } from "./state/session";
import { json, stubServer } from "./test-server";

beforeEach(freshTab);

const whoami = (...scopes: Scope[]): Routes => ({
  "GET /v2/whoami": () => json({ name: "fake-viewer", scopes }),
  "GET /v2/rules?limit=100": () => reply({ rules: [storedOut(RULE)], next_after: null }),
  "GET /v2/rules/hot/versions": () => reply({ versions: [storedOut(RULE, 2), storedOut(RULE, 1)], next_before: null }),
  "GET /v2/streams": () => json({ streams: [{ name: "sensors", description: "", fields: {} }] }),
  "GET /v2/webhooks": () =>
    json({ webhooks: [{ id: "w1", url: "https://example.test/hook", description: "", rule_ids: [], header_names: [], stats: null }] }),
});

const known = (scopes: Scope[]) => waitFor(() => expect(session.get().scopes).toEqual(scopes));
const row = async (name: string) => within((await screen.findByRole("link", { name })).closest("li")!);

test("admin implies every scope; unknown scopes hide nothing", () => {
  expect(allows(["admin"], "write")).toBe(true);
  expect(allows(["read"], "write")).toBe(false);
  expect(allows(["read", "write"], "write")).toBe(true);
  expect(allows(null, "ingest")).toBe(true);
});

test("a read token: no New rule, Delete or switch to turn a rule off", async () => {
  await openApp("#/rules", whoami("read"));
  await known(["read"]);
  const hot = await row("Too hot");
  expect(hot.queryByRole("switch")).toBeNull();
  expect(hot.getByText("Active")).toBeTruthy();
  expect(hot.queryByRole("button", { name: "Delete Too hot" })).toBeNull();
  expect(screen.queryByRole("link", { name: "New rule" })).toBeNull();
  expect(hot.getByRole("button", { name: "Versions of Too hot" })).toBeTruthy();
});

test("a read token sees the versions of a rule without Restore", async () => {
  const { user } = await openApp("#/rules", whoami("read"));
  await known(["read"]);
  await user.click((await row("Too hot")).getByRole("button", { name: "Versions of Too hot" }));
  const dialog = within(await screen.findByRole("dialog"));
  await dialog.findAllByText(/Version 1|version 1/i);
  expect(dialog.queryByRole("button", { name: /Restore/ })).toBeNull();
});

test("a write token has every control", async () => {
  await openApp("#/rules", whoami("read", "write"));
  await known(["read", "write"]);
  const hot = await row("Too hot");
  expect(hot.getByRole("switch", { name: "Active: Too hot" })).toBeTruthy();
  expect(hot.getByRole("button", { name: "Delete Too hot" })).toBeTruthy();
  expect(screen.getByRole("link", { name: "New rule" })).toBeTruthy();
});

test("with a read token the editor only shows the rule", async () => {
  const { user } = await openApp("#/rules/hot", whoami("read"));
  await known(["read"]);
  await screen.findByText("This token can only read rules: changes cannot be saved.");
  expect(screen.queryByRole("button", { name: "Save and activate" })).toBeNull();
  expect(screen.queryByRole("textbox", { name: /What do you want|What should change/ })).toBeNull();
  const blocks = document.querySelector(".editor-main [inert]");
  expect(blocks).not.toBeNull();
  await user.click(screen.getByRole("radio", { name: "JSON" }));
  const box = screen.getByRole("textbox", { name: "The rule as JSON" }) as HTMLTextAreaElement;
  expect(box.readOnly).toBe(true);
  expect(box.value).toContain('"Too hot"');
});

test("a read token can try a rule but not send events to the live server", async () => {
  await openApp("#/test", { ...whoami("read"), "GET /v2/rules?limit=1000": () => reply({ rules: [storedOut(RULE)], next_after: null }) });
  await known(["read"]);
  await screen.findAllByText(/Too hot/);
  expect(screen.queryByRole("heading", { name: "Send to the live server" })).toBeNull();
});

test("an ingest token can send events to the live server", async () => {
  await openApp("#/test", { ...whoami("read", "ingest"), "GET /v2/rules?limit=1000": () => reply({ rules: [storedOut(RULE)], next_after: null }) });
  await known(["read", "ingest"]);
  expect(await screen.findByRole("heading", { name: "Send to the live server" })).toBeTruthy();
});

test("a read token sees streams and webhooks without changing them", async () => {
  await openApp("#/settings", whoami("read"));
  await known(["read"]);
  await screen.findByText("sensors");
  await screen.findByText("https://example.test/hook");
  expect(screen.queryByRole("button", { name: "Describe a stream" })).toBeNull();
  expect(screen.queryByRole("button", { name: "Add a webhook" })).toBeNull();
  expect(screen.queryByRole("button", { name: /^Delete/ })).toBeNull();
  expect(screen.getByText("What this token may do (its scopes): read.")).toBeTruthy();
});

test("a token is kept with its scopes when the server takes it", async () => {
  const calls = stubServer((c) =>
    c.headers.get("Authorization") === "Bearer fake-good" ? json({ name: "feed", scopes: ["ingest"] }) : json({}, 401),
  );
  await connect("fake-good");
  expect(calls.map((c) => c.path)).toEqual(["/v2/whoami"]);
  expect(session.get()).toMatchObject({ token: "fake-good", access: "granted", scopes: ["ingest"] });
  session.forget();
  expect(session.get().scopes).toBeNull();
});

test("a new token forgets the scopes of the old one", async () => {
  stubServer(() => json({ name: "x", scopes: ["read"] }));
  await connect("fake-first");
  expect(session.get().scopes).toEqual(["read"]);
  session.accept("fake-second");
  expect(session.get().scopes).toBeNull();
});
