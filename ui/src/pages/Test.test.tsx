import { screen, waitFor, within } from "@testing-library/react";
import { beforeEach, expect, test, vi } from "vitest";
import { parseJson } from "../api/json";
import { button, fail, freshTab, openApp, reply, RULE, type Routes, storedOut } from "../editor/test-app";
import { newRule } from "../rule/edit";
import type { Rule } from "../rule/model";
import { fixture } from "../rule/test-rules";
import { draft } from "../state/draft";
import { live } from "../state/live";
import { trial } from "../state/trial";

beforeEach(() => {
  freshTab();
  trial.reset();
  live.reset();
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

test("the fields whose type the rule does not compare", async () => {
  const mismatch = (path: string, field: string, expected: string, got: string, events: number) => ({ path, field, expected, got, events });
  const { user } = await open({
    "POST /v2/dry-run": () =>
      reply({
        matches: [],
        event_errors: [],
        stats: { events_processed: 3, events_rejected: 0, matches: 0 },
        type_mismatches: [
          mismatch("pattern", "temperature", "number", "string", 2),
          mismatch("pattern.steps.1.event", "paid", "boolean", "number", 1),
        ],
      }),
  });
  await write(user, '{"temperature": "91"}');
  await user.click(button("Run the test"));
  const found = within(screen.getByRole("region", { name: "Result" }));
  await found.findByText("Fields that the rule cannot compare");
  expect(found.getByText("“temperature” is text in 2 events, but the rule compares a number.")).toBeTruthy();
  expect(found.getByText("Step 2: “paid” is a number in 1 event, but the rule compares true or false.")).toBeTruthy();
});

test("no list of types when every field fits, or from an older server", async () => {
  const { user } = await open({ "POST /v2/dry-run": result([]) });
  await write(user, '{"temperature": 91}');
  await user.click(button("Run the test"));
  await screen.findByText(/raises no alert/);
  expect(screen.queryByText("Fields that the rule cannot compare")).toBeNull();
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

const JOIN = fixture("tpl_order_payment_join");

test("a rule of two streams: each event says its own, and the example has those of both", async () => {
  const { user, bodyOf } = await open({ "POST /v2/dry-run": result([alert(1)]) }, JOIN);
  expect(screen.getByText(/combines several streams/)).toBeTruthy();
  await user.click(button("Load an example"));
  await screen.findByText(/should raise an alert/);
  expect(events().value.split("\n").map((line) => (parseJson(line) as { stream: string }).stream)).toEqual(["order", "payment"]);
  await user.click(button("Run the test"));
  await screen.findByText(/raises 1 alert/);
  expect(bodyOf("POST", "/v2/dry-run")).toMatchObject({
    streams: ["order", "payment"],
    events: [{ order_id: "order-1" }, { order_id: "order-1" }],
  });
  expect(bodyOf("POST", "/v2/dry-run")).not.toHaveProperty("stream");
});

test("an event of such a rule without its stream is named, and nothing is sent", async () => {
  const { user, sent } = await open({}, JOIN);
  await write(user, '{"stream":"order","event":{}}\n{"order_id":1}');
  await user.click(button("Run the test"));
  await screen.findByText(/^Event 2 does not say its stream/);
  await user.click(button("Send live…"));
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(sent("POST", "/v2/dry-run")).toHaveLength(0);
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

const visit = async (user: Awaited<ReturnType<typeof open>>["user"]) => {
  await user.click(screen.getByRole("link", { name: "Settings" }));
  await user.click(screen.getByRole("link", { name: "Test" }));
  await screen.findByRole("textbox", { name: "Events to try" });
};

test("live: the events of each stream go to it, in their order", async () => {
  const { user, sent } = await open({ "POST /v2/events": () => reply({ accepted: 1, rejected: [] }, 202) }, JOIN);
  await write(user, '{"stream":"order","event":{"n":1}}\n{"stream":"payment","event":{"n":2}}');
  await visit(user);
  await user.click(button("Send live…"));
  expect(within(screen.getByRole("dialog")).getByText(/Stream: order, payment\./)).toBeTruthy();
  await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Send live" }));
  await screen.findByText("Accepted: 2.");
  expect(sent("POST", "/v2/events").map((c) => parseJson(c.body!))).toEqual([
    { stream: "order", events: [{ n: 1 }] },
    { stream: "payment", events: [{ n: 2 }] },
  ]);
});

test("live: goes on while the user is on another page, and the result is there afterwards", async () => {
  const answers: ((r: Response) => void)[] = [];
  const { user, sent } = await open({
    "GET /v2/health": HEALTH(2),
    "POST /v2/events": () => new Promise<Response>((resolve) => answers.push(resolve)),
  });
  await write(user, "{}\n{}\n{}");
  await sendLive(user);
  await waitFor(() => expect(answers).toHaveLength(1));
  await user.click(screen.getByRole("link", { name: "Settings" }));
  expect(sent("POST", "/v2/events")[0]!.signal?.aborted ?? false).toBe(false);
  const leave = new Event("beforeunload", { cancelable: true });
  window.dispatchEvent(leave);
  expect(leave.defaultPrevented).toBe(true);
  answers[0]!(reply({ accepted: 2, rejected: [] }, 202));
  await waitFor(() => expect(answers).toHaveLength(2));
  await user.click(screen.getByRole("link", { name: "Test" }));
  await screen.findByText("Sending: 2 of 3");
  await user.click(screen.getByRole("link", { name: "Settings" }));
  answers[1]!(reply({ accepted: 1, rejected: [] }, 202));
  await waitFor(() => expect(live.get()?.state).toBe("done"));
  await user.click(screen.getByRole("link", { name: "Test" }));
  await screen.findByText("Accepted: 3.");
});

test("live: the result goes away when the events or the rule change", async () => {
  const { user } = await open({ "POST /v2/events": () => reply({ accepted: 1, rejected: [] }, 202) });
  await write(user, "{}");
  await sendLive(user);
  await screen.findByText("Accepted: 1.");
  await user.type(events(), " ");
  expect(screen.queryByText("Accepted: 1.")).toBeNull();
  await sendLive(user);
  await screen.findByText("Accepted: 1.");
  await user.selectOptions(screen.getByRole("combobox", { name: "Rule" }), "Too cold");
  expect(screen.queryByText("Accepted: 1.")).toBeNull();
});

test("live: after a failure only the rest is sent, and the counts go on", async () => {
  let n = 0;
  const { user, bodyOf } = await open({
    "GET /v2/health": HEALTH(2),
    "POST /v2/events": () =>
      ++n === 2 ? fail(503, "backend_unavailable")
      : n === 1 ? reply({ accepted: 1, rejected: [{ index: 1, reason: "too deep" }] }, 202)
      : reply({ accepted: 0, rejected: [{ index: 0, reason: "too odd" }] }, 202),
  });
  await write(user, '{"i":1}\n{"i":2}\n{"i":3}');
  await sendLive(user);
  await user.click(await screen.findByRole("button", { name: "Send the rest…" }));
  const dialog = within(screen.getByRole("dialog"));
  expect(dialog.getByText(/Events: 1\./)).toBeTruthy();
  await user.click(dialog.getByRole("button", { name: "Send live" }));
  await screen.findByText("Accepted: 1.");
  expect(bodyOf("POST", "/v2/events")).toMatchObject({ events: [{ i: 3 }] });
  expect(screen.getByText("Event 2: too deep")).toBeTruthy();
  expect(screen.getByText("Event 3: too odd")).toBeTruthy();
});

test("live: when there was no answer, sending the rest warns that events can be there twice", async () => {
  const { user } = await open({ "POST /v2/events": () => new TypeError("offline") });
  await write(user, "{}");
  await sendLive(user);
  await user.click(await screen.findByRole("button", { name: "Send the rest…" }));
  expect(within(screen.getByRole("dialog")).getByText(/twice/)).toBeTruthy();
});

test("live: an event that no request can hold is left out and named; the others go", async () => {
  const { user, sent } = await open({
    "GET /v2/health": HEALTH(2),
    "POST /v2/events": (call) => reply({ accepted: (parseJson(call.body!) as { events: unknown[] }).events.length, rejected: [] }, 202),
  });
  await write(user, `{"i":1}\n{"x":"${"y".repeat(100_000)}"}\n{"i":3}`);
  await sendLive(user);
  await screen.findByText("Accepted: 2.");
  expect(sent("POST", "/v2/events")).toHaveLength(2);
  expect(screen.getByText("Event 2: it is larger than a request can be")).toBeTruthy();
});

test("live: an example goes with the current time, and the question says that it is one", async () => {
  const { user, bodyOf } = await open({ "POST /v2/events": () => reply({ accepted: 2, rejected: [] }, 202) });
  const clock = vi.spyOn(Date, "now").mockReturnValue(1_700_000_000_000);
  try {
    await user.click(button("Load an example"));
    clock.mockReturnValue(1_700_000_600_000);
    await user.click(button("Send live…"));
    expect(within(screen.getByRole("dialog")).getByText(/example events that this page made/)).toBeTruthy();
    await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Send live" }));
    await screen.findByText("Accepted: 2.");
    const { events: sentEvents } = bodyOf("POST", "/v2/events") as { events: { timestamp: number }[] };
    expect(sentEvents.at(-1)!.timestamp).toBeGreaterThan(1_700_000_590_000);
    expect(events().value).toContain(String(sentEvents[0]!.timestamp));
    await user.type(events(), "\n");
    clock.mockReturnValue(1_700_009_000_000);
    await user.click(button("Send live…"));
    const dialog = within(screen.getByRole("dialog"));
    expect(dialog.queryByText(/example events that this page made/)).toBeNull();
    expect(dialog.getByText(/The newest of these events is from/)).toBeTruthy();
  } finally {
    clock.mockRestore();
  }
});

test("a chosen rule that is not there is not replaced in silence", async () => {
  trial.change({ ruleId: "gone" });
  const { user } = await open();
  await screen.findByText(/“gone” is not available/);
  await user.click(button("Use this one"));
  expect(screen.queryByText(/is not available/)).toBeNull();
  expect(trial.get().ruleId).toBeNull();
});

test("the doubt about an example of a stored rule is still there after a visit to another page", async () => {
  const odd = storedOut({ ...RULE, id: "odd", name: "Odd", pattern: { kind: "event", stream: "s", alias: null, where: { kind: "and", items: [
    { kind: "cmp", field: "a", op: ">", value: 5 }, { kind: "cmp", field: "a", op: "<", value: 3 },
  ] } } });
  trial.change({ ruleId: "odd" });
  const { user } = await open({ [ALL]: () => reply({ rules: [odd], next_after: null }) }, null);
  await user.click(await screen.findByRole("button", { name: "Load an example" }));
  expect(screen.getByText(/may not raise an alert/)).toBeTruthy();
  await visit(user);
  expect(screen.getByText(/may not raise an alert/)).toBeTruthy();
});
