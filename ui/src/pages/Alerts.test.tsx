import { act, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { beforeEach, expect, test, vi } from "vitest";
import { parseJson } from "../api/json";
import { button, freshTab, openApp, reply, RULE, type Routes, storedOut } from "../editor/test-app";
import { setLang } from "../i18n";
import { session } from "../state/session";
import type { Call } from "../test-server";

beforeEach(freshTab);

const alert = (seq: number, more = {}) => ({
  match_id: `m${seq}`, rule_id: "hot", rule_name: "Too hot", severity: "warning", ts_ms: 1_700_000_000_000 + seq * 1000,
  partition_key: ["s1"], events: { _: [{ temperature: 90, sensor_id: `sensor-${seq}` }] },
  event_ts: { _: [1_700_000_000_000] }, event_ids: ["api:x:1"], details: {}, seq, ...more,
});

/** Streams that the test writes to, one per connection. */
function streams() {
  const open: { call: Call; send(text: string): void; end(): void }[] = [];
  const route = (call: Call) => {
    let control!: ReadableStreamDefaultController<Uint8Array>;
    const body = new ReadableStream<Uint8Array>({ start: (c) => void (control = c) });
    call.signal?.addEventListener("abort", () => {
      try {
        control.close();
      } catch {
        // ended already
      }
    });
    open.push({ call, send: (text) => control.enqueue(new TextEncoder().encode(text)), end: () => control.close() });
    return new Response(body, { headers: { "Content-Type": "text/event-stream" } });
  };
  return { open, route };
}
const sse = (...alerts: { seq: number }[]) =>
  alerts.map((a) => `event: alert\nid: ${a.seq}\ndata: ${JSON.stringify(a)}\n\n`).join("");

const RECENT = "GET /v2/alerts?limit=500";
const STREAM = "GET /v2/alerts/stream";
const RULES = { "GET /v2/rules?limit=1000": () => reply({ rules: [storedOut(RULE), storedOut({ ...RULE, id: "cold", name: "Too cold" })], next_after: null }) };

async function open(recent: { seq: number }[], routes: Routes = {}, latest = recent.at(-1)?.seq ?? 0) {
  const live = streams();
  const app = await openApp("#/alerts", {
    ...RULES,
    [RECENT]: () => reply({ alerts: recent, latest_seq: latest, latest_cursor: String(latest) }),
    [STREAM]: live.route,
    ...routes,
  });
  return { ...app, live };
}
const rows = () => screen.queryAllByRole("listitem").filter((li) => li.closest(".alerts"));
const times = () => rows().length;

test("recent alerts, newest first, then the live ones from the last number on", async () => {
  const { live } = await open([alert(1), alert(2)], {}, 7);
  await screen.findByText("Live");
  expect(live.open[0]!.call.headers.get("Last-Event-ID")).toBe("7");
  expect(times()).toBe(2);
  act(() => live.open[0]!.send(sse(alert(8, { rule_name: "Fresh" }))));
  await screen.findByText("Fresh");
  expect(rows()[0]!.textContent).toContain("Fresh");
});

test("an alert that comes twice is there once", async () => {
  const { live } = await open([alert(1), alert(2)], {}, 1);
  await screen.findByText("Live");
  live.open[0]!.send(sse(alert(2), alert(3)));
  await waitFor(() => expect(times()).toBe(3));
});

test("keeps the newest 500", async () => {
  const { live } = await open(Array.from({ length: 499 }, (_, i) => alert(i + 1)));
  await screen.findByText("Live");
  live.open[0]!.send(sse(...Array.from({ length: 30 }, (_, i) => alert(500 + i, { rule_name: `New ${i}` }))));
  await screen.findByText("New 29");
  expect(times()).toBe(500);
}, 30_000);

test("opens an alert to see its events", async () => {
  const { user } = await open([alert(1, { details: { agg: "avg", value: 88.5, count: 3 } })]);
  await screen.findByText("Live");
  expect(screen.queryByText("sensor-1")).toBeNull();
  await user.click(rows()[0]!.querySelector("summary")!);
  await screen.findByText("sensor-1");
  expect(screen.getByText("Measured average: 88.5 (events: 3)")).toBeTruthy();
  expect(screen.getByRole("link", { name: "Open the rule" }).getAttribute("href")).toBe("#/rules/hot");
});

test("shows measures with all their digits, without the noise of a fraction", async () => {
  const cases = [
    ["123456789", "123456789"], ["12345678901234567890", "12345678901234567890"], ["9007199254740993.0", "9007199254740993"],
    ["1234567.891", "1234567.891"], ["88.33333333333333", "88.333333"], ["0.30000000000000004", "0.3"], ["-250000001", "-250000001"],
  ];
  const { user } = await open(
    cases.map(([value], i) => alert(i + 1, { details: { agg: "sum", value: parseJson(value!), count: 3 } })),
  );
  await screen.findByText("Live");
  for (const row of rows()) await user.click(row.querySelector("summary")!);
  for (const [, shown] of cases) await screen.findByText(`Measured sum: ${shown} (events: 3)`);
});

test("names the key of an alert only if its events have the fields", async () => {
  await open([alert(1, { partition_key: [null] }), alert(2, { partition_key: ["a", null, 7] })]);
  await screen.findByText("Live");
  expect(rows()[0]!.textContent).toContain("For a, 7");
  expect(rows()[1]!.textContent).not.toContain("For");
});

test("an alert that the server cut still shows", async () => {
  const { events: _, event_ts: __, details: ___, partition_key: ____, ...stub } = alert(1);
  const { user } = await open([{ ...stub, truncated: true } as unknown as { seq: number }]);
  await screen.findByText("Live");
  await user.click(rows()[0]!.querySelector("summary")!);
  await screen.findByText(/too large/);
});

test("filters by severity here and by rule at the server", async () => {
  const cold = streams();
  const { user, live } = await open([alert(1), alert(2, { severity: "critical" })], {
    [`${RECENT}&rule_id=cold`]: () => reply({ alerts: [], latest_seq: 2, latest_cursor: "2" }),
    [`${STREAM}?rule_id=cold`]: cold.route,
  });
  await screen.findByText("Live");
  await user.selectOptions(screen.getByRole("combobox", { name: "Severity" }), "Critical");
  expect(times()).toBe(1);
  await user.selectOptions(screen.getByRole("combobox", { name: "Rule" }), "Too cold");
  await screen.findByText("No alert fits the filters");
  await waitFor(() => expect(cold.open).toHaveLength(1));
  expect(live.open[0]!.call.signal?.aborted).toBe(true);
  await user.click(button("Clear the filters"));
  await waitFor(() => expect(times()).toBe(2));
});

test("pause stops the list, not the stream", async () => {
  const { user, live } = await open([alert(1)]);
  await screen.findByText("Live");
  await user.click(button("Pause"));
  live.open[0]!.send(sse(alert(2), alert(3)));
  await screen.findByText("New: 2");
  expect(times()).toBe(1);
  await user.click(button("Resume"));
  await waitFor(() => expect(times()).toBe(3));
  expect(live.open).toHaveLength(1);
});

test("alerts that arrive at the moment of resuming are not lost", async () => {
  const { user, live } = await open([alert(1)]);
  await screen.findByText("Live");
  await user.click(button("Pause"));
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
  try {
    live.open[0]!.send(sse(alert(2), alert(3)));
    for (let i = 0; i < 5; i++) await new Promise((resolve) => setImmediate(resolve));
    act(() => {
      vi.advanceTimersByTime(1000);
      fireEvent.click(button("Resume"));
    });
  } finally {
    vi.useRealTimers();
  }
  await waitFor(() => expect(times()).toBe(3));
});

test("many alerts of one severity do not push out those of another", async () => {
  const { user, live } = await open([alert(1, { severity: "critical", rule_name: "Fire" })]);
  await screen.findByText("Live");
  live.open[0]!.send(sse(...Array.from({ length: 600 }, (_, i) => alert(2 + i, { severity: "info", rule_name: `Info ${i}` }))));
  await screen.findByText("Info 599");
  expect(times()).toBe(500);
  expect(screen.queryByText("Fire")).toBeNull();
  await user.selectOptions(screen.getByRole("combobox", { name: "Severity" }), "Critical");
  await screen.findByText("Fire");
  expect(times()).toBe(1);
}, 30_000);

test("a filter says that older alerts were not loaded", async () => {
  const { user } = await open(Array.from({ length: 500 }, (_, i) => alert(i + 1)));
  await screen.findByText("Live");
  await user.selectOptions(screen.getByRole("combobox", { name: "Severity" }), "Critical");
  await screen.findByText(/may have older ones/);
}, 30_000);

test("shows that it reconnects, and a gap", async () => {
  const { live } = await open([alert(1)]);
  await screen.findByText("Live");
  live.open[0]!.end();
  await screen.findByText("Reconnecting");
  await waitFor(() => expect(live.open).toHaveLength(2), { timeout: 3000 });
  expect(live.open[1]!.call.headers.get("Last-Event-ID")).toBe("1");
  live.open[1]!.send('event: gap\ndata: {"oldest_seq": 5}\n\n');
  await screen.findByText(/Some alerts are missing/);
});

test("a new token does not load the page again", async () => {
  const { live, sent } = await open([alert(1)]);
  await screen.findByText("Live");
  act(() => session.accept("another"));
  await waitFor(() => expect(live.open).toHaveLength(2));
  expect(sent("GET", "/v2/alerts?limit=500")).toHaveLength(1);
  expect(times()).toBe(1);
});

test("nothing yet: the way to send events, or to a first rule", async () => {
  const first = await open([]);
  await screen.findByText("No alerts yet");
  expect(screen.getByRole("link", { name: "Send events" }).getAttribute("href")).toBe("#/test");
  first.unmount();
  await open([], { "GET /v2/rules?limit=1000": () => reply({ rules: [], next_after: null }) });
  await screen.findByText(/There are no rules yet/);
  expect(within(screen.getByRole("main")).getByRole("link", { name: "Create the first rule" })).toBeTruthy();
});

/** As an instance with a config topic answers: cursors, and no `seq`. */
const replicated = (n: number, ts: number, more = {}) => {
  const { seq: _, ...rest } = alert(n, { ts_ms: ts, rule_name: `Alert ${n}`, ...more });
  return { ...rest, cursor: `v1.t.${n}-0` };
};
const cursorSse = (...alerts: { match_id: string; cursor: string }[]) =>
  alerts.map(({ cursor, ...a }) => `id: ${cursor}\nevent: alert\ndata: ${JSON.stringify(a)}\n\n`).join("");

test("alerts without seq: from the latest cursor, told apart by match_id, by their time", async () => {
  const live = streams();
  const recent = [replicated(1, 1_700_000_001_000), replicated(2, 1_700_000_003_000)];
  await openApp("#/alerts", {
    ...RULES,
    [RECENT]: () => reply({ alerts: recent, latest_cursor: "v1.t.2-0" }),
    [STREAM]: live.route,
  });
  await screen.findByText("Live");
  expect(live.open[0]!.call.headers.get("Last-Event-ID")).toBe("v1.t.2-0");
  expect(rows().map((r) => r.textContent)).toEqual([expect.stringContaining("Alert 2"), expect.stringContaining("Alert 1")]);
  // another instance sends its partitions in another order: one again, and an older one
  live.open[0]!.send(cursorSse(replicated(2, 1_700_000_003_000), replicated(3, 1_700_000_002_000), replicated(4, 1_700_000_004_000)));
  await screen.findByText("Alert 4");
  const names = rows().map((r) => /Alert \d/.exec(r.textContent ?? "")?.[0]);
  expect(names).toEqual(["Alert 4", "Alert 2", "Alert 3", "Alert 1"]);
});

test("alerts of the same time stay newest first", async () => {
  await open([alert(1, { ts_ms: 5, rule_name: "Older" }), alert(2, { ts_ms: 5, rule_name: "Newer" })]);
  await screen.findByText("Live");
  expect(rows().map((r) => /Older|Newer/.exec(r.textContent ?? "")?.[0])).toEqual(["Newer", "Older"]);
});

test("a late alert older than all those kept of its severity is not cut in silence", async () => {
  const { live } = await open(Array.from({ length: 500 }, (_, i) => alert(i + 10)));
  await screen.findByText("Live");
  live.open[0]!.send(sse(alert(1, { ts_ms: 1 })));
  await screen.findByText("Alerts that came but are not in the list, as they are older than all those kept here: 1.");
  expect(times()).toBe(500);
}, 30_000);

test("during a pause, an alert that is shown already is not counted as new", async () => {
  const { user, live } = await open([alert(1)]);
  await screen.findByText("Live");
  await user.click(button("Pause"));
  live.open[0]!.send(sse(alert(1), alert(2)));
  await screen.findByText("New: 1");
  await user.click(button("Resume"));
  await waitFor(() => expect(times()).toBe(2));
});

test("a gap of the alerts topic is told, in both languages", async () => {
  const { live } = await open([alert(1)]);
  await screen.findByText("Live");
  live.open[0]!.send('event: gap\ndata: {"cursor": "v1.u.0"}\n\nid: v1.u.0\n\n');
  await screen.findByText(/removed by retention, or the topic was created again/);
  act(() => setLang("es"));
  await screen.findByText(/borradas por la retención, o el topic se creó de nuevo/);
});

test("leaving the page ends the stream", async () => {
  const { user, live } = await open([]);
  await screen.findByText("Live");
  await user.click(screen.getByRole("link", { name: "Settings" }));
  expect(live.open[0]!.call.signal?.aborted).toBe(true);
});
