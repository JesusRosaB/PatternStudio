import { screen, waitFor, within } from "@testing-library/react";
import { beforeEach, expect, test } from "vitest";
import { button, fail, freshTab, openApp, reply, type Routes } from "../editor/test-app";

beforeEach(freshTab);

const LIMITS = { max_ingest_batch: 1000, max_body_bytes: 1_048_576, max_event_bytes: 65_536, max_dryrun_events: 10_000 };
const HEALTH: Routes = { "GET /v2/health": () => reply({ status: "ok", version: "2.0.0", limits: LIMITS }) };
const HOOK = {
  id: "w1", url: "https://chat.example/...", header_names: ["Authorization"], rule_ids: ["hot"], description: "Night shift",
  created_at_ms: 1, stats: { sent: 3, queue_depth: 1, dropped_overflow: 1, dropped_client_error: 0, dropped_failed: 1, dropped_blocked: 0 },
  owned: true, signed: true,
};
const SECRET = "whsec_AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";
const card = async (name: string) => within(await screen.findByRole("region", { name }));

test("health and limits in words", async () => {
  await openApp("#/settings", HEALTH);
  const server = await card("Server");
  await server.findByText("2.0.0");
  expect(server.getByText("Working")).toBeTruthy();
  expect(server.getByText("1,000")).toBeTruthy();
  expect(server.getByText("1 MB")).toBeTruthy();
  expect(server.getByText("64 KB")).toBeTruthy();
});

test("streams: add, refuse a name that is there, edit and delete", async () => {
  let streams: { name: string; fields: Record<string, string>; description: string }[] = [{ name: "auth", fields: { user: "string" }, description: "Logins" }];
  const { user, bodyOf, sent } = await openApp("#/settings", {
    ...HEALTH,
    "GET /v2/streams": () => reply({ streams }),
    "PUT /v2/streams/pay": () => {
      streams = [...streams, { name: "pay", fields: { amount: "number" }, description: "" }];
      return reply(streams[1], 201);
    },
    "PUT /v2/streams/auth": () => reply(streams[0]),
    "GET /v2/streams/pay": () => fail(404, "stream_not_found"),
    // someone else described it after the list was loaded
    "GET /v2/streams/late": () => reply({ name: "late", fields: {}, description: "" }),
    "GET /v2/streams/auth": () => reply(streams[0]),
    "DELETE /v2/streams/auth": () => {
      streams = streams.slice(1);
      return new Response(null, { status: 204 });
    },
  });
  const list = await card("Streams");
  await list.findByText("Logins");
  await user.click(button("Describe a stream"));
  let dialog = within(screen.getByRole("dialog"));
  await user.type(dialog.getByLabelText("Name"), "auth");
  await user.click(dialog.getByRole("button", { name: "Save" }));
  expect((await dialog.findByRole("alert")).textContent).toContain("described already");
  await user.clear(dialog.getByLabelText("Name"));
  await user.type(dialog.getByLabelText("Name"), "late");
  await user.click(dialog.getByRole("button", { name: "Save" }));
  expect((await dialog.findByRole("alert")).textContent).toContain("described already");
  expect(sent("PUT", "/v2/streams/late")).toHaveLength(0);
  await user.clear(dialog.getByLabelText("Name"));
  await user.type(dialog.getByLabelText("Name"), "pay");
  await user.type(dialog.getByLabelText("Field 1"), "amount");
  await user.selectOptions(dialog.getByLabelText("Type of field 1"), "Number");
  await user.click(dialog.getByRole("button", { name: "Save" }));
  await list.findByText("pay");
  expect(bodyOf("PUT", "/v2/streams/pay")).toEqual({ description: "", fields: { amount: "number" } });

  await user.click(button("Edit auth"));
  dialog = within(screen.getByRole("dialog", { name: "Stream auth" }));
  await user.click(dialog.getByRole("button", { name: "Add a field" }));
  await user.type(dialog.getByLabelText("Field 2"), "ip");
  await user.click(dialog.getByRole("button", { name: "Save" }));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(bodyOf("PUT", "/v2/streams/auth")).toEqual({ description: "Logins", fields: { user: "string", ip: "string" } });

  await user.click(button("Delete auth"));
  await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Delete" }));
  await waitFor(() => expect(list.queryByText("Logins")).toBeNull());
  expect(sent("DELETE", "/v2/streams/auth")).toHaveLength(1);
});

test("webhooks: what the server tells, add with a secret that is never shown, delete", async () => {
  let hooks = [HOOK];
  const { user, bodyOf, container } = await openApp("#/settings", {
    ...HEALTH,
    "GET /v2/webhooks": () => reply({ webhooks: hooks }),
    "POST /v2/webhooks": () => {
      hooks = [...hooks, { ...HOOK, id: "w2", url: "https://other.example/...", description: "Second", rule_ids: [] }];
      return reply({ ...hooks[1], secret: SECRET }, 201);
    },
    "DELETE /v2/webhooks/w1": () => {
      hooks = hooks.slice(1);
      return new Response(null, { status: 204 });
    },
  });
  const list = await card("Webhooks");
  await list.findByText("Night shift");
  expect(list.getByText("Sent: 3. Waiting: 1. Lost: 2.")).toBeTruthy();
  expect(list.getByText("Rules: hot")).toBeTruthy();

  await user.click(button("Add a webhook"));
  const dialog = within(screen.getByRole("dialog"));
  await user.click(dialog.getByRole("button", { name: "Add a webhook" }));
  expect(dialog.getByRole("alert").textContent).toContain("https://");
  await user.type(dialog.getByLabelText("Address"), "https://other.example/s3cret-path");
  await user.click(dialog.getByRole("button", { name: "Add a header" }));
  await user.type(dialog.getByLabelText("Name of header 1"), "Authorization");
  const value = dialog.getByLabelText("Value of header 1");
  expect(value).toHaveProperty("type", "password");
  await user.type(value, "Bearer t0p");
  await user.click(dialog.getByRole("button", { name: "Add a webhook" }));
  const shown = within(await screen.findByRole("dialog", { name: "Webhook added" }));
  expect(shown.getByLabelText("Signing secret")).toHaveProperty("value", SECRET);
  expect(JSON.stringify([{ ...sessionStorage }, { ...localStorage }])).not.toContain(SECRET);
  await user.click(shown.getByRole("button", { name: "Close" }));
  await list.findByText("Second");
  expect(bodyOf("POST", "/v2/webhooks")).toEqual({
    url: "https://other.example/s3cret-path", headers: { Authorization: "Bearer t0p" }, rule_ids: [], description: "",
  });
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(container.ownerDocument.documentElement.outerHTML).not.toMatch(/t0p|s3cret|whsec_/);
  expect(JSON.stringify([{ ...sessionStorage }, { ...localStorage }])).not.toMatch(/t0p|s3cret|whsec_/);
  expect(list.queryByText(/not signed/)).toBeNull();

  await user.click(button("Delete Night shift"));
  await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Delete" }));
  await waitFor(() => expect(list.queryByText("Night shift")).toBeNull());
});

test("a webhook of 2.1 says that it is not signed", async () => {
  await openApp("#/settings", {
    ...HEALTH,
    "GET /v2/webhooks": () => reply({ webhooks: [{ ...HOOK, signed: false }] }),
  });
  const list = await card("Webhooks");
  await list.findByText("Night shift");
  expect(list.getByText(/^Its requests are not signed/).textContent).toContain("/v2/webhooks/w1/secret");
});

test("a webhook that another instance delivers has no numbers here", async () => {
  await openApp("#/settings", {
    ...HEALTH,
    "GET /v2/webhooks": () => reply({ webhooks: [{ ...HOOK, stats: null, owned: false }] }),
  });
  const list = await card("Webhooks");
  await list.findByText("Night shift");
  expect(list.getByText(/^Another instance of the server/)).toBeTruthy();
  expect(list.queryByText(/^Sent:/)).toBeNull();
});

test("a refused webhook keeps what was written", async () => {
  const { user } = await openApp("#/settings", {
    ...HEALTH,
    "GET /v2/webhooks": () => reply({ webhooks: [] }),
    "POST /v2/webhooks": () => fail(422, "invalid_webhook"),
  });
  await user.click(await screen.findByRole("button", { name: "Add a webhook" }));
  const dialog = within(screen.getByRole("dialog"));
  await user.type(dialog.getByLabelText("Address"), "http://localhost/x");
  await user.click(dialog.getByRole("button", { name: "Add a webhook" }));
  expect((await dialog.findByRole("alert")).textContent).toContain("does not take this webhook");
  expect(dialog.getByLabelText("Address")).toHaveProperty("value", "http://localhost/x");
});
