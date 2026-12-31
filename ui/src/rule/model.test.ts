import { expect, test } from "vitest";
import { parseJson, toJson } from "../api/json";
import { translator } from "../i18n";
import { diagram } from "./diagram";
import { addChild, getAt, setAt, wrap } from "./edit";
import { fixture, fixtures, places, rulesText } from "./test-rules";
import model from "./fixtures/model.json";
import {
  AGGREGATORS,
  type AllOf,
  type And,
  type AnyOf,
  type Cmp,
  CONTIGUITIES,
  EMITS,
  type EventNode,
  isRef,
  isRule,
  type Not,
  OPS,
  type Or,
  PATTERN_KINDS,
  PREDICATE_KINDS,
  readRule,
  type Quantifier,
  type Ref,
  type Rule,
  type SequenceNode,
  SEVERITIES,
  SKIPS,
  type Step,
  STEP_MODES,
  TIME_SEMANTICS,
  WINDOW_OPS,
  WINDOW_TYPES,
  type WindowNode,
  type WindowSpec,
} from "./model";

interface Types {
  Ref: Ref;
  Cmp: Cmp;
  And: And;
  Or: Or;
  Not: Not;
  EventNode: EventNode;
  Quantifier: Quantifier;
  Step: Step;
  SequenceNode: SequenceNode;
  WindowSpec: WindowSpec;
  WindowNode: WindowNode;
  AllOf: AllOf;
  AnyOf: AnyOf;
  Rule: Rule;
}
type Fields = typeof model.fields;
type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;
type Compared = { [K in keyof Fields]: Same<keyof Fields[K], keyof Types[K & keyof Types]> };

// `npm run typecheck` fails here when a type and the Python model do not have the same fields
const sameModels: Same<keyof Fields, keyof Types> = true;
const sameFields: Compared = {
  Ref: true,
  Cmp: true,
  And: true,
  Or: true,
  Not: true,
  EventNode: true,
  Quantifier: true,
  Step: true,
  SequenceNode: true,
  WindowSpec: true,
  WindowNode: true,
  AllOf: true,
  AnyOf: true,
  Rule: true,
};

test("the types and the choices are those of the Python model", () => {
  expect(sameModels && Object.values(sameFields).every(Boolean)).toBe(true);
  const kinds = Object.values(model.fields).flatMap((f) => ("kind" in f ? [f.kind.default] : []));
  expect(kinds.sort()).toEqual([...PATTERN_KINDS, ...PREDICATE_KINDS].sort());
  expect(model.choices).toEqual({
    "Cmp.op": OPS,
    "WindowNode.op": WINDOW_OPS,
    "WindowNode.agg": AGGREGATORS,
    "Step.mode": STEP_MODES,
    "Step.contiguity": CONTIGUITIES,
    "WindowSpec.type": WINDOW_TYPES,
    "WindowNode.emit": EMITS,
    "Rule.severity": SEVERITIES,
    "Rule.time_semantics": TIME_SEMANTICS,
    "Rule.skip": SKIPS,
  });
});

test("a rule that is not edited keeps its text", () => {
  expect(`${toJson(parseJson(rulesText), 2)}\n`).toBe(rulesText);
});

test("a reference has only the key ref, with a text", () => {
  expect(isRef({ ref: "a.b" })).toBe(true);
  for (const value of [{ ref: 1 }, { ref: "a.b", x: 1 }, "a.b", null, ["ref"], undefined]) {
    expect(isRef(value), toJson(value)).toBe(false);
  }
});

test("every fixture is a rule, also with only the fields that have no default", () => {
  for (const [id, rule] of Object.entries(fixtures())) expect(isRule(rule), id).toBe(true);
  const small = '{"ir_version":3,"id":"a","name":"","pattern":{"kind":"event"}}';
  expect(isRule(parseJson(small))).toBe(true);
  for (const text of ["null", "[]", "1.0", "{}", small.replace("event", "x"), small.replace("3", "2"), small.replace("3", "4")]) {
    expect(isRule(parseJson(text)), text).toBe(false);
  }
});

test("whatever isRule accepts can be drawn", () => {
  const t = translator("en");
  let refused = 0;
  let drawn = 0;
  for (const id of ["conditions", "numbers", "sequence", "groups"]) {
    const rule = fixture(id);
    for (const [path] of places(rule)) {
      for (const junk of [undefined, null, 5, "x", true, [], [null], {}, { kind: "cmp" }]) {
        if (junk === undefined && typeof path.at(-1) === "number") continue;
        const changed: unknown = setAt(rule, path, junk);
        if (isRule(changed)) {
          expect(() => diagram(changed, t), `${id} ${path.join(".")} ${toJson(junk)}`).not.toThrow();
          drawn++;
        } else refused++;
      }
    }
  }
  expect(Math.min(refused, drawn)).toBeGreaterThan(100);
});

test("a window needs a value, which can be null", () => {
  const window = (rest: string) =>
    parseJson(`{"ir_version":3,"id":"a","name":"","pattern":{"kind":"window","field":"f",
      "agg":"avg","op":">","window":{"type":"tumbling","size_ms":1000}${rest}}}`);
  expect(isRule(window(""))).toBe(false);
  expect(isRule(window(',"value":null'))).toBe(true);
});

test("readRule fills in the kind that the event of a step may leave out", () => {
  const text = `{"ir_version":3,"id":"a","name":"","pattern":{"kind":"any_of","items":[
    {"kind":"sequence","steps":[{"event":{"stream":"s"}},{"event":{"kind":"event"}}]}]}}`;
  expect(isRule(parseJson(text))).toBe(false);
  const rule = readRule(parseJson(text))!;
  const event = ["pattern", "items", 0, "steps", 0, "event"];
  expect(getAt(rule, event)).toEqual({ kind: "event", stream: "s" });
  expect(getAt(addChild(rule, event, "cmp"), [...event, "where", "kind"])).toBe("cmp");
  expect(() => wrap(rule, event, "all_of")).toThrow(RangeError);
});

test("readRule gives a complete rule back as it is and refuses the rest", () => {
  for (const [id, rule] of Object.entries(fixtures())) expect(readRule(rule), id).toBe(rule);
  const wrong = { kind: "sequence", steps: [{ event: { kind: "window" } }, null, { event: 1 }] };
  for (const value of [null, 1, [], {}, { pattern: wrong }, { pattern: { kind: "any_of" } }]) {
    expect(readRule(value)).toBeNull();
  }
});

test("readRule refuses what is nested deeper than the server takes", () => {
  let where: object = { kind: "cmp", field: "f", op: "exists" };
  for (let i = 0; i < 20_000; i++) where = { kind: "not", item: where };
  const deep = { ir_version: 3, id: "a", name: "", pattern: { kind: "event", where } };
  expect(readRule(deep)).toBeNull();
});
