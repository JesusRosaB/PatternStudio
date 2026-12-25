import { describe, expect, test } from "vitest";
import { parseJson } from "../api/json";
import { translator } from "../i18n";
import {
  describeEvent,
  describeNode,
  describePredicate,
  describeStep,
  describeValue,
  duration,
} from "./describe";
import type { Cmp, Num, PatternNode, Predicate, Step } from "./model";

const en = translator("en");
const es = translator("es");
const pred = (text: string) => parseJson(text) as Predicate;
const cmp = (op: string, value = "null") =>
  pred(`{"kind":"cmp","field":"f","op":"${op}","value":${value}}`) as Cmp;

test.each([
  ["0", "0 ms"],
  ["999", "999 ms"],
  ["1000", "1 s"],
  ["1500", "1 s 500 ms"],
  ["90000", "1 min 30 s"],
  ["3600000", "1 h"],
  ["176400000", "2 d 1 h"],
  ["6e4", "1 min"],
  ["-5", "-5 ms"],
  ["1.5", "1.5 ms"],
  ["12345678901234567890", "12345678901234567890 ms"],
])("duration of %s", (text, expected) => {
  expect(duration(parseJson(text) as Num)).toBe(expected);
});

test("values keep their digits, texts have quotes and references do not", () => {
  const of = (text: string) => describeValue(parseJson(text) as Cmp["value"]);
  expect(of("12345678901234567890")).toBe("12345678901234567890");
  expect(of("30.0")).toBe("30.0");
  expect(of('"a\\"<b>"')).toBe('"a\\"<b>"');
  expect(of('{"ref":"a.temp"}')).toBe("a.temp");
  expect(of('["a",9007199254740993,null]')).toBe('"a", 9007199254740993, null');
  expect(of('{"ref":"a","x":1.0}')).toBe('{"ref":"a","x":1.0}');
  expect(describeValue(undefined)).toBe("null");
});

describe("conditions", () => {
  test.each([
    [cmp(">=", "30.0"), "f ≥ 30.0", "f ≥ 30.0"],
    [cmp("==", '"x"'), 'f = "x"', 'f = "x"'],
    [cmp("between", "[1,2.0]"), "f between 1 and 2.0", "f entre 1 y 2.0"],
    [cmp("between", '{"ref":"a.r"}'), "f between a.r", "f entre a.r"],
    [cmp("in", '["a","b"]'), 'f is one of "a", "b"', 'f es uno de "a", "b"'],
    [cmp("starts_with", '"a"'), 'f starts with "a"', 'f empieza por "a"'],
    [cmp("exists", "1"), "f exists", "f existe"],
  ])("%j", (p, english, spanish) => {
    expect(describePredicate(en, p)).toBe(english);
    expect(describePredicate(es, p)).toBe(spanish);
  });

  test("groups inside groups have parentheses", () => {
    const a = cmp(">", "1");
    const both: Predicate = { kind: "and", items: [a, a] };
    expect(describePredicate(en, { kind: "or", items: [both, a] })).toBe("(f > 1 and f > 1) or f > 1");
    expect(describePredicate(es, { kind: "not", item: both })).toBe("no (f > 1 y f > 1)");
    expect(describePredicate(en, { kind: "not", item: { kind: "not", item: a } })).toBe("not (not (f > 1))");
    expect(describePredicate(en, { kind: "and", items: [{ kind: "or", items: [a] }, a] })).toBe(
      "f > 1 and f > 1",
    );
    const either: Predicate = { kind: "or", items: [a, a] };
    expect(
      describePredicate(en, { kind: "and", items: [{ kind: "and", items: [either] }, a] }),
    ).toBe("(f > 1 or f > 1) and f > 1");
  });
});

const step = (extra: Partial<Step>): Step => ({
  event: { kind: "event", stream: "auth" },
  ...extra,
});

test("events and steps", () => {
  expect(describeEvent(en, { kind: "event" })).toBe("default");
  expect(describeEvent(en, { kind: "event", stream: "s", alias: "a", where: cmp(">", "1") })).toBe(
    "s (a) · f > 1",
  );
  expect(describeStep(en, step({ quantifier: { min: 1, max: 1 } }))).toBe("auth");
  expect(describeStep(en, step({ quantifier: {} }))).toBe("auth");
  expect(describeStep(en, step({ quantifier: { min: 0 } }))).toBe("auth · 0–1 times");
  expect(describeStep(en, step({ quantifier: { min: 2, max: 2 } }))).toBe("auth · 2 times");
  expect(describeStep(es, step({ quantifier: { min: 3, max: null }, contiguity: "strict" }))).toBe(
    "auth · 3 veces o más, seguidas",
  );
  const all = { min: 2, max: 5, greedy: false, until: cmp(">", "1") };
  expect(describeStep(en, step({ quantifier: all }))).toBe(
    "auth · 2–5 times, as few as possible, until f > 1",
  );
  expect(describeStep(en, step({ mode: "not", quantifier: {} }))).toBe("No event from auth");
});

test("windows and groups", () => {
  const node = (text: string) => parseJson(text) as PatternNode;
  const window = (spec: string) =>
    node(
      `{"kind":"window","field":"amount","agg":"avg","op":">","value":30.0,"window":${spec},
        "where":{"kind":"cmp","field":"f","op":"exists"}}`,
    );
  expect(describeNode(en, window('{"type":"tumbling","size_ms":60000}'))).toBe(
    "average of amount > 30.0 · default · f exists · fixed windows of 1 min",
  );
  expect(describeNode(es, window('{"type":"sliding","size_ms":60000}'))).toContain(
    "ventana deslizante de 1 min",
  );
  expect(describeNode(en, window('{"type":"session","gap_ms":1000}'))).toContain(
    "sessions that end after 1 s without events",
  );
  expect(describeNode(en, window('{"type":"sliding"}'))).toContain("sliding window of ?");
  expect(describeNode(en, { kind: "sequence", steps: [], within_ms: 5000 })).toBe(
    "In this order · within 5 s",
  );
  expect(describeNode(en, { kind: "all_of", items: [] })).toBe("All of these, in any order");
  expect(describeNode(es, { kind: "any_of", items: [] })).toBe("Cualquiera de estos");
});
