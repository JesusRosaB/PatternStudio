import { screen, waitFor, within } from "@testing-library/react";
import { beforeEach, expect, test } from "vitest";
import { parseJson } from "../api/json";
import { button, fail, freshTab, openApp, reply, RULE, type Routes, storedOut } from "../editor/test-app";
import { newRule } from "../rule/edit";
import type { Rule } from "../rule/model";
import { fixture } from "../rule/test-rules";
import { draft } from "../state/draft";
import { trial } from "../state/trial";

beforeEach(() => {
  freshTab();
  trial.reset();
});

const ALL = "GET /v2/rules?limit=1000";
const cold = storedOut({ ...RULE, id: "cold", name: "Too cold", enabled: false });
const alert = (n: number, more = {}) => ({
  match_id: `m${n}`, rule_id: "hot", rule_name: "Too hot", severity: "warning", ts_ms: 1_700_000_000_000 + n,
  partition_key: ["s1"], events: { _: [{ temperature: 90 + n, note: "<img src=x>" }] },
  event_ts: { _: [1_700_000_000_000 + n] }, event_ids: [`dry-run:0:${n}`], details: {}, ...more,
});
const result = (matches: unknown[], stats = {}, event_errors: unknown[] = []) => () =>
  reply({ matches, event_errors, stats: { events_processed: 2, events_rejected: event_errors.length, matches: matches.length, ...stats } });

const events = () => screen.getByRole("textbox", { name: "Events to try" }) as HTMLTextAreaElement;
const open = async (routes: Routes = {}, rule: Rule | null = RULE) => {
  if (rule) draft.change({ rule });
  const app = await openApp("#/test", { [ALL]: () => reply({ rules: [cold], next_after: null }), ...routes });
  if (rule) await screen.findByRole("textbox", { name: "Events to try" });
  return app;
};
const write = async (user: Awaited<ReturnType<typeof open>>["user"], text: string) => {
  await user.clear(events());
  await user.click(events());
  await user.paste(text);
};

test("without any rule it leads to the editor", async () => {
  await open({ [ALL]: () => reply({ rules: [], next_after: null }) }, null);
  await screen.findByText("There is no rule to test yet");
  expect(screen.getByRole("link", { name: "Create the first rule" }).getAttribute("href")).toBe("#/rules/new");
});

test("an example of the draft, then the alerts with their events", async () => {
  const { user, bodyOf } = await open({ "POST /v2/dry-run": result([alert(1)]) });
  await user.click(button("Load an example"));
  expect(events().value.split("\n")).toHaveLength(2);
  await user.click(button("Run the test"));
  await screen.findByText("The rule raises 1 alert with these events.");
  const body = bodyOf("POST", "/v2/dry-run") as { rule: Rule; events: { temperature: number }[]; stream: string };
  expect(body.rule).toEqual(RULE);
  expect(body.stream).toBe("sensors");
  expect(Number(body.events[1]!.temperature)).toBeGreaterThan(80);
  const found = within(screen.getByRole("region", { name: "Result" }));
  expect(found.getByText("Event 2")).toBeTruthy(); // its number in the box, from 1
  expect(found.getByText("<img src=x>")).toBeTruthy();
});

test("a rule without id or name can be tried", async () => {
  const { user, bodyOf } = await open({ "POST /v2/dry-run": result([]) }, { ...newRule(), name: "x" });
  await write(user, "{}");
  await user.click(button("Run the test"));
  await screen.findByText(/raises no alert/);
  expect((bodyOf("POST", "/v2/dry-run") as { rule: Rule }).rule.id).not.toBe("");
});

test("a stored rule goes by its id", async () => {
  const { user, bodyOf } = await open({ "POST /v2/dry-run": result([]) });
  await screen.findByRole("option", { name: "Too cold" });
  await user.selectOptions(screen.getByRole("combobox", { name: "Rule" }), "Too cold");
  await write(user, '[{"a":1}]');
  await user.click(button("Run the test"));
  await screen.findByText(/raises no alert/);
  expect(bodyOf("POST", "/v2/dry-run")).toEqual({ rule_id: "cold", events: [{ a: 1 }], stream: "sensors" });
});

test("large integers reach the server with their digits", async () => {
  const { user, sent } = await open({ "POST /v2/dry-run": result([]) });
  await write(user, '{"id":12345678901234567890,"x":30.0}');
  await user.click(button("Run the test"));
  await screen.findByText(/raises no alert/);
  expect(sent("POST", "/v2/dry-run")[0]!.body).toContain('{"id":12345678901234567890,"x":30.0}');
});

test("events that are not JSON are named by their line, and nothing is sent", async () => {
  const { user, sent } = await open();
  await user.click(button("Run the test"));
  expect(screen.getByText("Write some events or load an example.")).toBeTruthy();
  await write(user, '{"a":1}\nnope');
  await user.click(button("Run the test"));
  expect(screen.getByText(/^Line 2 is not JSON/)).toBeTruthy();
  expect(sent("POST", "/v2/dry-run")).toHaveLength(0);
});

test("a rule that waits for an absence gets time after the last event", async () => {
  const { user, bodyOf } = await open({ "POST /v2/dry-run": result([]) }, fixture("unpaid"));
  await write(user, '{"timestamp":1000,"type":"order"}');
  await user.click(button("Run the test"));
  await screen.findByText(/raises no alert/);
  expect(bodyOf("POST", "/v2/dry-run")).toMatchObject({ final_watermark_ms: 601_000 });
});

test("no test runs while the time after the last event is not finished", async () => {
  const { user, sent } = await open({ "POST /v2/dry-run": result([]) }, fixture("sequence"));
  await write(user, "{}");
  const wait = within(screen.getByRole("group", { name: "Time that passes after the last event" })).getByRole("textbox");
  await user.clear(wait);
  await user.click(button("Run the test"));
  expect(sent("POST", "/v2/dry-run")).toHaveLength(0);
  expect(document.activeElement).toBe(wait);
});

test("says what was cut and which events were refused", async () => {
  const { user } = await open({
    "POST /v2/dry-run": result(
      Array.from({ length: 60 }, (_, i) => alert(i)),
      { matches_truncated: true, stopped_early: true },
      [{ index: 4, reason: "event must be a JSON object" }],
    ),
  });
  await write(user, "{}");
  await user.click(button("Run the test"));
  await screen.findByText(/more alerts than the server returns/);
  expect(screen.getByText("Event 5: event must be a JSON object")).toBeTruthy();
  const region = within(screen.getByRole("region", { name: "Result" }));
  const shown = region.getAllByText("Too hot").length;
  expect(shown).toBeLessThan(60);
  await user.click(button("Show more alerts"));
  expect(region.getAllByText("Too hot").length).toBeGreaterThan(shown);
});

test("an old result goes away when the events change", async () => {
  const { user } = await open({ "POST /v2/dry-run": result([alert(1)]) });
  await write(user, "{}");
  await user.click(button("Run the test"));
  await screen.findByText(/raises 1 alert/);
  await user.type(events(), " ");
  expect(screen.queryByText(/raises 1 alert/)).toBeNull();
});

test("a rule with problems leads back to the editor", async () => {
  const { user } = await open({
    "POST /v2/dry-run": () => fail(422, "invalid_rule", [{ path: "$", message: "sequence must have at least one step" }]),
  });
  await write(user, "{}");
  await user.click(button("Run the test"));
  await screen.findByText("The sequence has no steps.");
  expect(screen.getByText(/Solve them in the editor/)).toBeTruthy();
});

test("a rule of two streams: one is chosen, and the example has the events of that one", async () => {
  const { user, bodyOf } = await open({ "POST /v2/dry-run": result([]) }, fixture("tpl_order_payment_join"));
  expect(screen.getByText(/combines several streams/)).toBeTruthy();
  await user.selectOptions(screen.getByRole("combobox", { name: "Stream" }), "payment");
  await user.click(button("Load an example"));
  await user.click(button("Run the test"));
  await screen.findByText(/raises no alert/);
  expect(bodyOf("POST", "/v2/dry-run")).toMatchObject({ stream: "payment", events: [{ order_id: "order-1" }] });
  expect(screen.getByText(/only the events of one of its streams/)).toBeTruthy();
  expect(screen.queryByText(/Check the names of the fields/)).toBeNull();
});

test("an example is still an example after a visit to another page, but not for another rule", async () => {
  const { user } = await open();
  await write(user, '{"mine":1}');
  await user.click(button("Load an example"));
  await user.click(screen.getByRole("link", { name: "Settings" }));
  await user.click(screen.getByRole("link", { name: "Test" }));
  await screen.findByText(/should raise an alert/);
  await screen.findByRole("option", { name: "Too cold" });
  await user.selectOptions(screen.getByRole("combobox", { name: "Rule" }), "Too cold");
  expect(screen.queryByText(/should raise an alert/)).toBeNull();
  await user.click(button("Load an example"));
  await user.click(button("Bring back my events"));
  expect(events().value).toBe('{"mine":1}');
});

test("the example can be undone, and the events are kept while the user is on another page", async () => {
  const { user } = await open();
  await write(user, '{"mine":1}');
  await user.click(button("Load an example"));
  await user.click(button("Bring back my events"));
  expect(events().value).toBe('{"mine":1}');
  await user.click(screen.getByRole("link", { name: "Settings" }));
  await user.click(screen.getByRole("link", { name: "Test" }));
  await waitFor(() => expect(events().value).toBe('{"mine":1}'));
});

const HEALTH = (max: number) => () =>
  reply({ status: "ok", version: "2", limits: { max_ingest_batch: max, max_body_bytes: 100_000, max_event_bytes: 1000, max_dryrun_events: 3 } });

async function sendLive(user: Awaited<ReturnType<typeof open>>["user"]) {
  await user.click(button("Send live…"));
  await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Send live" }));
}

test("live: asks first, splits by the limits and counts the events from the first one", async () => {
  let n = 0;
  const { user, sent } = await open({
    "GET /v2/health": HEALTH(2),
    "POST /v2/events": () => reply(++n === 2 ? { accepted: 1, rejected: [{ index: 1, reason: "too deep" }] } : { accepted: 2, rejected: [] }, 202),
  });
  await write(user, [1, 2, 3, 4, 5, 6].map((i) => `{"i":${i}}`).join("\n"));
  await user.click(button("Send live…"));
  expect(sent("POST", "/v2/events")).toHaveLength(0);
  await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Cancel" }));
  expect(sent("POST", "/v2/events")).toHaveLength(0);
  await sendLive(user);
  await screen.findByText(/Accepted: 5\./);
  expect(sent("POST", "/v2/events").map((c) => (parseJson(c.body!) as { events: unknown[] }).events.length)).toEqual([2, 2, 2]);
  expect(screen.getByText("Event 4: too deep")).toBeTruthy();
  expect(screen.getByRole("link", { name: "See the alerts" }).getAttribute("href")).toBe("#/alerts");
});

test("live: stops at the first failure and says how far it got", async () => {
  let n = 0;
  const { user, sent } = await open({
    "GET /v2/health": HEALTH(2),
    "POST /v2/events": () => (++n === 1 ? reply({ accepted: 2, rejected: [] }, 202) : fail(503, "backend_unavailable")),
  });
  await write(user, [1, 2, 3, 4, 5, 6].map((i) => `{"i":${i}}`).join("\n"));
  await sendLive(user);
  await screen.findByText(/Stopped after 2 of 6 events/);
  expect(sent("POST", "/v2/events")).toHaveLength(2);
});

test("more events than a test may have are not sent", async () => {
  const { user, sent } = await open({ "GET /v2/health": HEALTH(2) });
  await write(user, "{}\n{}\n{}\n{}");
  await user.click(button("Run the test"));
  await screen.findByText(/at most 3 events at once, and these are 4/);
  expect(sent("POST", "/v2/dry-run")).toHaveLength(0);
});
