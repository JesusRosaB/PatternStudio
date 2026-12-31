import { describe, expect, test } from "vitest";
import { parseJson, toJson } from "../api/json";
import { exampleEvents, readEvents, splitBatches, splitStreams, streamsOf, waitOf, wrap } from "./events";
import type { Json, PatternNode, Predicate, Rule } from "./model";
import { regexSample } from "./regex";
import { fixture, fixtures } from "./test-rules";

const NOW = 1_700_000_000_000;
const BASE: Rule = { ir_version: 2, id: "r", name: "R", pattern: { kind: "event" } };
const ruleOf = (pattern: PatternNode, more: Partial<Rule> = {}): Rule => ({ ...BASE, pattern, ...more });
const only = (where: Predicate, more: Partial<Rule> = {}) => {
  const { events, sure } = exampleEvents(ruleOf({ kind: "event", where }, more), NOW);
  return { event: events.at(-1)!.event, sure, events };
};
const cmp = (field: string, op: string, value?: unknown) => ({ kind: "cmp", field, op, value }) as Predicate;
const bodies = (rule: Rule) =>
  exampleEvents(rule, NOW).events.map(({ event: { timestamp: _, ...rest } }) => rest);

describe("example events", () => {
  test("one condition: an event that does not match, then one that does", () => {
    const { events, sure } = exampleEvents(fixture("hot"), NOW);
    expect(sure).toBe(true);
    expect(events).toHaveLength(2);
    const [normal, hot] = events.map((e) => e.event);
    expect(Number(normal!.temperature)).toBeLessThanOrEqual(80);
    expect(Number(hot!.temperature)).toBeGreaterThan(80);
    expect(hot!.sensor_id).toBe("sensor-1");
    expect(normal!.sensor_id).toBe("sensor-1");
    expect(Number(hot!.timestamp)).toBeGreaterThan(Number(normal!.timestamp));
    expect(Number(hot!.timestamp)).toBeLessThanOrEqual(NOW);
  });

  test.each<[string, unknown, (v: Json | undefined) => boolean]>([
    ["==", "failure", (v) => v === "failure"],
    ["==", true, (v) => v === true],
    ["!=", "x-1", (v) => v !== undefined && v !== "x-1"],
    ["between", [500, 599], (v) => Number(v) >= 500 && Number(v) <= 599],
    ["in", ["a", "b"], (v) => v === "a"],
    ["contains", "err", (v) => String(v).includes("err")],
    ["starts_with", "test-", (v) => String(v).startsWith("test-")],
    ["ends_with", ".exe", (v) => String(v).endsWith(".exe")],
    ["regex", "^[A-Z]{2}\\d+$", (v) => /^[A-Z]{2}\d+$/.test(String(v))],
    ["exists", null, (v) => v !== undefined && v !== null],
    ["<", 0.5, (v) => Number(v) < 0.5],
    ["<=", -4, (v) => Number(v) <= -4],
  ])("%s %j", (op, value, good) => {
    const { event, sure } = only(cmp("x", op, value));
    expect(sure).toBe(true);
    expect(good(event.x)).toBe(true);
  });

  test("an integer above 2^53 keeps its digits", () => {
    const { event } = only(parseJson('{"kind":"cmp","field":"id","op":"==","value":12345678901234567890}') as Predicate);
    expect(toJson(event.id)).toBe("12345678901234567890");
  });

  test("several conditions on one field, groups and negation", () => {
    const { event, sure } = only({
      kind: "and",
      items: [
        cmp("t", ">", 10),
        cmp("t", "<", 12),
        { kind: "not", item: { kind: "or", items: [cmp("host", "starts_with", "test-"), cmp("t", "==", 11)] } },
        { kind: "or", items: [{ kind: "and", items: [cmp("a", "==", 1), cmp("a", "==", 2)] }, cmp("b", "==", "yes")] },
      ],
    });
    expect(sure).toBe(true);
    expect(Number(event.t)).toBeGreaterThan(10);
    expect(Number(event.t)).toBeLessThan(12);
    expect(event.t).not.toBe(11);
    expect(event.b).toBe("yes");
    expect(String(event.host ?? "")).not.toMatch(/^test-/);
  });

  test("says so when no event can match", () => {
    const { sure, events } = only({ kind: "and", items: [cmp("a", "==", 1), cmp("a", "==", 2)] });
    expect(sure).toBe(false);
    expect(events.length).toBeGreaterThan(0);
  });

  test("a sequence repeats a step as often as needed, for one partition and in time", () => {
    const rule = fixture("brute-force");
    expect(bodies(rule)).toEqual([
      ...Array(3).fill({ user: "user-1", type: "login_failed" }),
      { user: "user-1", type: "login_ok" },
    ]);
    const times = exampleEvents(rule, NOW).events.map((e) => Number(e.event.timestamp));
    expect(times.toSorted((a, b) => a - b)).toEqual(times);
    expect(times.at(-1)! - times[0]!).toBeLessThanOrEqual(120_000);
  });

  test("a reference to an earlier step", () => {
    const [order, payment] = bodies(fixture("big-pay"));
    expect(Number(payment!.amount)).toBeGreaterThan(Number(order!.amount));
    expect(payment!.order_id).toBe(order!.order_id);
  });

  test("an absence needs no second event, but time", () => {
    expect(bodies(fixture("unpaid"))).toEqual([{ customer_id: "customer-1", type: "order" }]);
    expect(waitOf(fixture("unpaid"))).toBe(600_000);
    expect(waitOf(fixture("hot"))).toBeNull();
  });

  test("a value of the partition field that the rule asks for is the same in every event", () => {
    const event = (where: Predicate | null) => ({ event: { kind: "event" as const, where } });
    const rule = ruleOf(
      { kind: "sequence", steps: [event(null), event(cmp("user", "==", "root"))] },
      { partition_by: ["user"] },
    );
    expect(bodies(rule)).toEqual([{ user: "root" }, { user: "root" }]);
  });

  test("windows: enough events in one window", () => {
    const high = exampleEvents(fixture("avg-temp"), NOW).events;
    const mean = high.reduce((sum, e) => sum + Number(e.event.temperature), 0) / high.length;
    expect(mean).toBeGreaterThan(75);
    const buckets = new Set(high.map((e) => Math.floor(Number(e.event.timestamp) / 60_000)));
    expect(buckets.size).toBe(1);
    expect(bodies(fixture("session-burst"))).toHaveLength(101);
  });

  test("two streams: each event knows its own", () => {
    const rule = fixture("tpl_order_payment_join");
    expect(streamsOf(rule)).toEqual(["order", "payment"]);
    expect(exampleEvents(rule, NOW).events.map((e) => e.stream)).toEqual(["order", "payment"]);
    const [order, payment] = bodies(rule);
    expect(payment!.order_id).toBe(order!.order_id);
  });

  test("every fixture gets events that can be sent", () => {
    for (const [id, rule] of Object.entries(fixtures())) {
      const { events } = exampleEvents(rule, NOW);
      expect(events.length, id).toBeGreaterThan(0);
      for (const { event } of events) expect(parseJson(toJson(event)), id).toEqual(event);
    }
  });
});

test.each(["^\\d{3}-[a-f]+$", "(foo|bar)\\.exe", "\\w+@\\w+\\.com", "a?b*c", "[^a]z", "(?:x){2,}"])(
  "a text for the regular expression %s",
  (pattern) => expect(regexSample(pattern)).toMatch(new RegExp(pattern)),
);

describe("events that a user wrote", () => {
  test("a list, one per line, and one object over several lines", () => {
    expect(readEvents('[{"a":1},{"a":2}]')).toEqual({ events: [{ a: 1 }, { a: 2 }], errors: [] });
    expect(readEvents('{"a":1}\r\n\n  {"a":2}\n')).toEqual({ events: [{ a: 1 }, { a: 2 }], errors: [] });
    expect(readEvents('{\n "a": 1\n}').events).toEqual([{ a: 1 }]);
    expect(readEvents("  ")).toEqual({ events: [], errors: [] });
  });

  test("the lines with an error, by their number", () => {
    const { errors } = readEvents('{"a":1}\n\n{"a":\n{"a":3}\nnope');
    expect(errors.map((e) => e.line)).toEqual([3, 5]);
    expect(readEvents('[{"a":1},').errors).toHaveLength(1);
    expect(readEvents('[{"a":1},').errors[0]!.line).toBeNull();
  });

  test("large integers keep their digits", () => {
    expect(toJson(readEvents('{"id":12345678901234567890}').events)).toBe('[{"id":12345678901234567890}]');
  });
});

describe("events with their stream", () => {
  test("what the example writes is read again", () => {
    const { events } = exampleEvents(fixture("tpl_order_payment_join"), NOW);
    expect(events.map((e) => e.stream)).toEqual(["order", "payment"]);
    const read = readEvents(events.map((e) => toJson(wrap(e))).join("\n"));
    expect(splitStreams(read.events)).toEqual({
      streams: ["order", "payment"],
      events: events.map((e) => e.event),
      wrong: [],
    });
  });

  test("the positions of those that do not say it", () => {
    const good = { stream: "a", event: {} };
    const bad = [{}, 1, null, { stream: "a" }, { stream: "", event: {} }, { stream: 1, event: {} }];
    const more = [{ stream: "x".repeat(65), event: {} }, { ...good, other: 1 }];
    expect(splitStreams([good, ...bad, ...more]).wrong).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
  });
});

describe("batches", () => {
  const all = (stream: string, events: unknown[]) => events.map(() => stream);

  const size = (stream: string, events: unknown[]) => new TextEncoder().encode(toJson({ stream, events })).length;

  test("by number of events", () => {
    const { batches } = splitBatches(all("s", [1, 2, 3, 4, 5]), [1, 2, 3, 4, 5], { events: 2, bytes: 1000 });
    expect(batches).toEqual([
      { stream: "s", start: 0, events: [1, 2] },
      { stream: "s", start: 2, events: [3, 4] },
      { stream: "s", start: 4, events: [5] },
    ]);
    expect(splitBatches([], [], { events: 2, bytes: 1000 })).toEqual({ batches: [], tooLarge: [] });
  });

  test("by bytes, not characters, up to the last one", () => {
    const events = Array.from({ length: 20 }, (_, i) => ({ text: "ñ€".repeat(i) }));
    const bytes = 200;
    const { batches } = splitBatches(all("señal", events), events, { events: 1000, bytes });
    expect(batches.flatMap((b) => b.events)).toEqual(events);
    for (const [i, b] of batches.entries()) {
      expect(size("señal", b.events)).toBeLessThanOrEqual(bytes);
      const next = batches[i + 1];
      if (next) expect(size("señal", [...b.events, next.events[0]])).toBeGreaterThan(bytes);
    }
  });

  test("an event larger than a whole batch stays out, and the positions of the others are kept", () => {
    const big = { text: "x".repeat(300) };
    expect(splitBatches(all("s", [1, 2, 3, 4, 5]), [big, 1, big, 2, 3], { events: 10, bytes: 100 })).toEqual({
      batches: [{ stream: "s", start: 1, events: [1] }, { stream: "s", start: 3, events: [2, 3] }],
      tooLarge: [0, 2],
    });
  });

  test("each one is of one stream, and the order of the events stays", () => {
    const { batches } = splitBatches(["a", "a", "b", "a"], [1, 2, 3, 4], { events: 10, bytes: 1000 });
    expect(batches).toEqual([
      { stream: "a", start: 0, events: [1, 2] },
      { stream: "b", start: 2, events: [3] },
      { stream: "a", start: 3, events: [4] },
    ]);
  });
});
