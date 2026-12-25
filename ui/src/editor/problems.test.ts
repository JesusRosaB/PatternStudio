import { expect, test } from "vitest";
import { translator } from "../i18n";
import { getAt } from "../rule/edit";
import { fixture } from "../rule/test-rules";
import { blockOf, resolvePlace, toProblems } from "./problems";

const t = translator("en");

test.each([
  ["sequence", "pattern.sequence.steps.1.event.where.cmp.value", "pattern.steps.1.event.where.value"],
  ["sequence", "pattern.steps[1].event.where", "pattern.steps.1.event.where"],
  ["sequence", "pattern.sequence.steps.1.quantifier.until.not.item.cmp.op", "pattern.steps.1.quantifier.until.item.op"],
  ["sequence", "pattern.sequence.steps.99.event", "pattern.steps"],
  ["groups", "pattern.any_of.items.0.all_of.items.2.window.window.gap_ms", "pattern.items.0.items.2.window.gap_ms"],
  ["groups", "pattern.items[0].items[2].value", "pattern.items.0.items.2.value"],
  ["groups", "severity", "severity"],
  ["groups", "$", ""],
])("%s: %s is %s", (id, place, expected) => {
  const rule = fixture(id);
  const path = resolvePlace(rule, place);
  expect(path.join(".")).toBe(expected);
  expect(getAt(rule, path)).not.toBeUndefined();
});

test("the block of a place is its nearest pattern, step or condition", () => {
  const sequence = fixture("sequence");
  const block = (path: (string | number)[]) => blockOf(sequence, path)?.join(".");
  expect(block(["pattern", "steps", 1, "event", "where", "value"])).toBe("pattern.steps.1.event.where");
  expect(block(["pattern", "steps", 1, "event", "stream"])).toBe("pattern.steps.1");
  expect(block(["pattern", "within_ms"])).toBe("pattern");
  expect(block(["name"])).toBeUndefined();
  expect(blockOf(fixture("numbers"), ["pattern", "where", "items", 2, "value", "items"])?.join(".")).toBe(
    "pattern.where.items.2",
  );
});

test("known messages are translated and others stay", () => {
  const [known, other] = toProblems(t, null, [
    { path: "$", message: "reference to unknown or later alias: 'a.<b>'" },
    { path: "x", message: "something new" },
  ]);
  expect(known).toEqual({ message: "“a.<b>” refers to a step that is not before this one.", place: "", block: null });
  expect(other).toEqual({ message: "something new", place: "x", block: null });
});
