import { expect, test } from "vitest";
import { toJson } from "../api/json";
import { addChild, getAt, move, newNode, newPredicate, newRule, removeAt, setAt, wrap } from "./edit";
import { fixture, fixtures, freeze, places } from "./test-rules";
import model from "./fixtures/model.json";
import { isRule, PATTERN_KINDS, type Path, PREDICATE_KINDS, type Rule } from "./model";

const all = Object.entries(fixtures());
const same = (a: unknown, b: unknown, what: string) => expect(toJson(a), what).toBe(toJson(b));

/** Places of nodes with one of `kinds`; the content of a `value` is data, not nodes. */
function nodes(rule: Rule, kinds: readonly string[]): Path[] {
  return places(rule)
    .filter(([path, v]) => !path.includes("value") && kinds.includes((v as { kind: string })?.kind))
    .map(([path]) => path);
}

test("setAt changes one place, and setting the old value takes it back", () => {
  for (const [id, rule] of all) {
    for (const [path, old] of places(rule)) {
      const what = `${id} ${path.join(".")}`;
      const changed = setAt(rule, path, "new");
      expect(getAt(changed, path), what).toBe("new");
      same(setAt(changed, path, old), rule, what);
    }
  }
});

test("setAt keeps the other parts as they are, not copies", () => {
  const rule = fixture("sequence");
  const changed = setAt(rule, ["pattern", "steps", 1, "event", "stream"], "x");
  expect(getAt(changed, ["pattern", "steps", 0])).toBe(getAt(rule, ["pattern", "steps", 0]));
  expect(getAt(changed, ["pattern", "steps", 1, "quantifier"])).toBe(
    getAt(rule, ["pattern", "steps", 1, "quantifier"]),
  );
  expect(changed.tags).toBe(rule.tags);
});

test("numbers that JavaScript would change survive an edit next to them", () => {
  const changed = setAt(fixture("numbers"), ["name"], "n");
  same(changed, { ...fixture("numbers"), name: "n" }, "numbers");
  expect(toJson(changed)).toContain("[9007199254740993,30.0,1e-07,-0.0]");
});

test("setAt with undefined takes a field out", () => {
  expect(setAt(newRule(), ["tags"], undefined)).not.toHaveProperty("tags");
});

test("a place that does not exist: getAt gives undefined and setAt throws", () => {
  const rule = fixture("numbers");
  expect(getAt(rule, ["pattern", "steps", 0])).toBeUndefined();
  expect(getAt(rule, ["constructor"])).toBeUndefined();
  expect(getAt(rule, ["cooldown_ms", "value"])).toBeUndefined(); // inside a LosslessNumber
  expect(() => setAt(rule, ["pattern", "steps", 0], 1)).toThrow(RangeError);
  expect(() => setAt(rule, ["cooldown_ms", "value"], "1")).toThrow(RangeError);
  expect(() => setAt(fixture("sequence"), ["pattern", "steps", 99], 1)).toThrow(RangeError);
  expect(() => setAt(fixture("sequence"), ["pattern", "steps", 0], undefined)).toThrow(RangeError);
});

test("addChild adds at the end, and removeAt takes it back", () => {
  let count = 0;
  for (const [id, rule] of all) {
    const add = (path: Path, list: string, kind: Parameters<typeof addChild>[2]) => {
      const changed = addChild(rule, path, kind);
      const length = (getAt(rule, [...path, list]) as unknown[]).length;
      expect(getAt(changed, [...path, list])).toHaveLength(length + 1);
      expect(isRule(changed)).toBe(true);
      same(removeAt(changed, [...path, list, length]), rule, `${id} ${path.join(".")} ${kind}`);
      count++;
    };
    for (const path of nodes(rule, ["sequence"])) add(path, "steps", "event");
    for (const path of nodes(rule, ["all_of", "any_of"])) {
      for (const kind of PATTERN_KINDS) add(path, "items", kind);
    }
    for (const path of nodes(rule, ["and", "or"])) {
      for (const kind of PREDICATE_KINDS) add(path, "items", kind);
    }
  }
  expect(count).toBeGreaterThan(50);
});

test("addChild of a condition to an event or window: the first, then joined with and", () => {
  for (const kind of ["event", "window"] as const) {
    const rule = freeze(setAt(newRule(), ["pattern"], newNode(kind)));
    const where = (r: Rule) => getAt(r, ["pattern", "where"]);
    const one = freeze(addChild(rule, ["pattern"], "cmp"));
    expect(where(one)).toEqual(newPredicate("cmp"));
    same(removeAt(one, ["pattern", "where"]), rule, kind);
    const two = freeze(addChild(one, ["pattern"], "or"));
    expect(where(two)).toEqual({ kind: "and", items: [where(one), newPredicate("or")] });
    const three = addChild(two, ["pattern"], "cmp");
    expect((where(three) as { items: unknown[] }).items).toHaveLength(3);
  }
});

test("addChild refuses what a node cannot hold", () => {
  const sequence = fixture("sequence");
  expect(() => addChild(sequence, ["pattern"], "window")).toThrow(RangeError);
  expect(() => addChild(sequence, ["pattern"], "cmp")).toThrow(RangeError);
  expect(() => addChild(sequence, ["pattern", "steps", 0], "cmp")).toThrow(RangeError);
  expect(() => addChild(sequence, ["pattern", "steps", 0, "event", "where"], "cmp")).toThrow(RangeError);
  expect(() => addChild(fixture("groups"), ["pattern"], "and")).toThrow(RangeError);
  expect(() => addChild(newRule(), ["pattern"], "event")).toThrow(RangeError);
});

test("removeAt empties an optional part and removes a wrapper with its only content", () => {
  const rule = fixture("sequence");
  const until: Path = ["pattern", "steps", 1, "quantifier", "until"];
  expect(getAt(removeAt(rule, until), until)).toBeNull();
  same(removeAt(rule, [...until, "item"]), removeAt(rule, until), "not");
  same(
    removeAt(rule, ["pattern", "steps", 2, "event"]),
    removeAt(rule, ["pattern", "steps", 2]),
    "step",
  );
  expect(() => removeAt(rule, ["pattern"])).toThrow(RangeError);
  expect(() => removeAt(rule, [])).toThrow(RangeError);
  expect(() => removeAt(rule, ["pattern", "steps", 99])).toThrow(RangeError);
});

test("move and the opposite move give the same rule", () => {
  let count = 0;
  for (const [id, rule] of all) {
    for (const [path, value] of places(rule)) {
      if (!Array.isArray(value)) continue;
      for (let i = 0; i + 1 < value.length; i++) {
        const moved = move(rule, [...path, i], 1);
        expect(getAt(moved, [...path, i + 1])).toBe(value[i]);
        expect(getAt(moved, [...path, i])).toBe(value[i + 1]);
        same(move(moved, [...path, i + 1], -1), rule, `${id} ${path.join(".")} ${i}`);
        count++;
      }
    }
  }
  expect(count).toBeGreaterThan(50);
});

test("move goes several places, and stays when there is no such place", () => {
  const rule = { ...newRule(), tags: ["a", "b", "c"] };
  expect(move(rule, ["tags", 0], 2).tags).toEqual(["b", "c", "a"]);
  expect(move(rule, ["tags", 0], -1)).toBe(rule);
  expect(move(rule, ["tags", 2], 1)).toBe(rule);
  expect(() => move(rule, ["name"], 1)).toThrow(RangeError);
});

test("wrap puts a node into a new one, and its content set back undoes it", () => {
  for (const [id, rule] of all) {
    const check = (path: Path, kind: Parameters<typeof wrap>[2], inside: Path) => {
      const changed = wrap(rule, path, kind);
      expect(getAt(changed, [...path, "kind"])).toBe(kind);
      expect(getAt(changed, [...path, ...inside])).toBe(getAt(rule, path));
      expect(isRule(changed)).toBe(true);
      same(setAt(changed, path, getAt(changed, [...path, ...inside])), rule, `${id} ${kind}`);
    };
    for (const path of nodes(rule, PREDICATE_KINDS)) {
      check(path, "and", ["items", 0]);
      check(path, "or", ["items", 0]);
      check(path, "not", ["item"]);
    }
    for (const path of nodes(rule, PATTERN_KINDS)) {
      if (path.at(-1) === "event") {
        expect(() => wrap(rule, path, "all_of")).toThrow(RangeError); // a step holds one event
        continue;
      }
      check(path, "all_of", ["items", 0]);
      check(path, "any_of", ["items", 0]);
      if (getAt(rule, [...path, "kind"]) === "event") check(path, "sequence", ["steps", 0, "event"]);
      else expect(() => wrap(rule, path, "sequence")).toThrow(RangeError);
    }
  }
});

test("wrap refuses the wrong kind of node", () => {
  const rule = fixture("conditions");
  expect(() => wrap(rule, ["pattern"], "and")).toThrow(RangeError);
  expect(() => wrap(rule, ["pattern"], "event")).toThrow(RangeError);
  expect(() => wrap(rule, ["pattern", "where"], "any_of")).toThrow(RangeError);
  expect(() => wrap(rule, ["pattern", "where"], "cmp")).toThrow(RangeError);
  expect(() => wrap(rule, ["name"], "and")).toThrow(RangeError);
});

test("new parts have every field, with the defaults of the Python model", () => {
  const check = (name: keyof typeof model.fields, value: object, chosen: string[] = []) => {
    const fields: [string, { default?: unknown; required?: boolean }][] = Object.entries(model.fields[name]);
    expect(Object.keys(value).sort(), name).toEqual(fields.map(([f]) => f).sort());
    for (const [field, info] of fields) {
      if ("default" in info && !chosen.includes(field)) {
        expect(value[field as never], `${name}.${field}`).toEqual(info.default);
      }
    }
  };
  check("Rule", newRule());
  check("EventNode", newNode("event"));
  const sequence = newNode("sequence");
  check("SequenceNode", sequence);
  check("Step", sequence.steps[0]!);
  const window = newNode("window");
  check("WindowNode", window);
  check("WindowSpec", window.window, ["size_ms"]);
  check("AllOf", newNode("all_of"));
  check("AnyOf", newNode("any_of"));
  check("Cmp", newPredicate("cmp"), ["value"]);
  check("And", newPredicate("and"));
  check("Or", newPredicate("or"));
  check("Not", newPredicate("not"));
});

test("new parts are rules of their own: nothing is shared", () => {
  expect(newRule()).toEqual(newRule());
  expect(newRule().pattern).not.toBe(newRule().pattern);
  expect(newRule().tags).not.toBe(newRule().tags);
  for (const kind of PATTERN_KINDS) {
    expect(isRule({ ...newRule(), pattern: newNode(kind) }), kind).toBe(true);
  }
});

test("length is not a place of a list", () => {
  const rule = freeze({ ...newRule(), tags: ["a", "b"] });
  expect(getAt(rule, ["tags", "length"])).toBeUndefined();
  expect(() => setAt(rule, ["tags", "length"], 1)).toThrow(RangeError);
  expect(() => removeAt(rule, ["tags", "length"])).toThrow(RangeError);
  expect(() => move(rule, ["tags", "length"], 1)).toThrow(RangeError);
});

test("addChild keeps the fields that an `and` has besides its items", () => {
  const where = { kind: "and", items: [newPredicate("cmp")], note: "kept" };
  const changed = addChild(setAt(newRule(), ["pattern", "where"], where), ["pattern"], "cmp");
  expect(getAt(changed, ["pattern", "where", "note"])).toBe("kept");
  expect(getAt(changed, ["pattern", "where", "items"])).toHaveLength(2);
});
