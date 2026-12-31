import { fireEvent, screen, within } from "@testing-library/react";
import { beforeEach, expect, test } from "vitest";
import { getAt, newNode, setAt } from "../rule/edit";
import { fixtures } from "../rule/test-rules";
import { isRule, type Path, PATTERN_KINDS, type PatternNode, type Rule, WINDOW_OPS } from "../rule/model";
import { loadDraft } from "../state/draft";
import { convert } from "./blocks/edits";
import { button, freshTab, openApp, reply, RULE, storedOut } from "./test-app";

beforeEach(freshTab);

async function openRule(rule: Rule) {
  const app = await openApp("#/rules/hot", {
    "GET /v2/rules/hot": () => reply(storedOut({ ...rule, id: "hot" })),
  });
  await screen.findByRole("heading", { name: "What to detect" });
  return app;
}
const withPattern = (pattern: PatternNode) => ({ ...RULE, pattern });
const at = (...path: Path) => getAt(loadDraft()!, ["pattern", ...path]);
const block = (path: string) => within(document.querySelector<HTMLElement>(`[data-path="${path}"]`)!);
const focused = () => (document.activeElement as HTMLElement).dataset;
const sequence = (...streams: string[]): PatternNode => ({
  ...newNode("sequence"),
  steps: streams.map((stream) => ({
    ...newNode("sequence").steps[0]!,
    event: { ...newNode("event"), stream },
  })),
});

test("steps are added, moved with the focus, removed and brought back", async () => {
  const { user } = await openRule(withPattern(sequence("a", "b")));
  await user.click(button("Add a step"));
  expect(focused().path).toBe("pattern.steps.2");
  const streams = () => (at("steps") as { event: { stream: string } }[]).map((s) => s.event.stream);
  expect(streams()).toEqual(["a", "b", "default"]);
  await user.click(block("pattern.steps.0").getByRole("button", { name: "Move down" }));
  expect(streams()).toEqual(["b", "a", "default"]);
  expect(focused().control).toBe("down");
  await user.keyboard("{Enter}");
  expect(streams()).toEqual(["b", "default", "a"]);
  expect(focused().path).toBe("pattern.steps.2"); // at the end the button is off
  await user.click(block("pattern.steps.0").getByRole("button", { name: "Remove" }));
  expect(streams()).toEqual(["default", "a"]);
  expect(focused().path).toBe("pattern");
  await user.click(button("Undo the removal"));
  expect(streams()).toEqual(["b", "default", "a"]);
});

test("the last step stays", async () => {
  await openRule(withPattern(sequence("a")));
  expect(block("pattern.steps.0").getByRole("button", { name: "Remove" })).toHaveProperty("disabled", true);
});

test("a number of times is written without the choice jumping", async () => {
  const { user } = await openRule(withPattern(sequence("a", "b")));
  await user.selectOptions(block("pattern.steps.1").getByLabelText("How many times"), "exactly");
  const count = block("pattern.steps.1").getByLabelText("Times");
  await user.clear(count);
  await user.type(count, "12"); // goes through 1, which is also "once"
  expect(at("steps", 1, "quantifier")).toEqual({ min: 12, max: 12, greedy: true, until: null });
  await user.selectOptions(block("pattern.steps.1").getByLabelText("How many times"), "once");
  expect(at("steps", 1, "quantifier")).toBeNull();
});

test("until and greedy survive a change of the number of times", async () => {
  const rule = fixtures().sequence!;
  const { user } = await openRule(rule);
  const old = getAt(rule, ["pattern", "steps", 1, "quantifier"]) as object;
  await user.selectOptions(block("pattern.steps.1").getByLabelText("How many times"), "between");
  expect(at("steps", 1, "quantifier")).toEqual({ ...old, min: 2, max: 5 });
});

test("a step that must not happen loses its name and repetitions, and undo brings them back", async () => {
  const { user } = await openRule(fixtures().sequence!);
  const old = at("steps", 1);
  await user.selectOptions(block("pattern.steps.1").getByLabelText("Step 2"), "not");
  expect(at("steps", 1)).toMatchObject({ mode: "not", quantifier: null, event: { alias: null } });
  await user.click(button("Undo the change"));
  expect(at("steps", 1)).toEqual(old);
});

test("times are written with a unit", async () => {
  const { user } = await openRule(withPattern({ ...newNode("sequence"), within_ms: 90_000 }));
  const limit = within(screen.getByRole("group", { name: "Time limit for all of it" }));
  const number = limit.getByRole("textbox");
  const unit = limit.getByRole("combobox");
  expect([number, unit].map((c) => (c as HTMLInputElement).value)).toEqual(["90", "s"]);
  await user.clear(number);
  expect(at("within_ms")).toBeNull();
  await user.type(number, "60");
  expect(at("within_ms")).toBe(60_000);
  expect(unit).toHaveProperty("value", "s"); // not "1 min" while writing
  await user.selectOptions(unit, "min");
  expect(at("within_ms")).toBe(3_600_000);
  await user.clear(number);
  await user.type(number, "1,5");
  expect(at("within_ms")).toBe(90_000);
  await user.type(number, "x");
  expect(limit.getByRole("alert").textContent).toBe("Write a number of time units");
  expect(at("within_ms")).toBe(3_600_000); // from before "1,5x"
  await user.tab();
  expect(limit.getByRole("alert")).toBeTruthy(); // what is wrong does not go away unseen
  expect(number).toHaveProperty("value", "1,5x");
});

test("a condition: field, comparison and value of the right type", async () => {
  const { user } = await openRule(withPattern(newNode("event")));
  await user.click(button("Add a condition"));
  expect(focused().path).toBe("pattern.where");
  await user.type(screen.getByLabelText("Field"), "temp");
  await user.selectOptions(screen.getByLabelText("Comparison"), ">=");
  const value = screen.getByLabelText("Value");
  await user.clear(value);
  expect(at("where", "value")).toBe(0); // an empty box is no number
  await user.type(value, "7,5");
  expect(at("where")).toEqual({ kind: "cmp", field: "temp", op: ">=", value: 7.5 });
  await user.selectOptions(screen.getByLabelText("Type of value"), "text");
  expect(at("where", "value")).toBe("7.5");
  await user.selectOptions(screen.getByLabelText("Comparison"), "between");
  await user.selectOptions(screen.getByLabelText("Comparison"), "in");
  await user.click(button("Add a value"));
  expect(at("where", "value")).toEqual(["7.5", ""]); // made of the text, not of the range in between
  await user.selectOptions(screen.getByLabelText("Comparison"), "exists");
  expect(at("where", "value")).toBeNull();
  expect(screen.queryByLabelText("Value")).toBeNull();
});

test.each([
  ["another type", "abc", ["Type of value", "number"]],
  ["another comparison", ["a", "b", "c"], ["Comparison", "=="]],
  ["no value", "abc", ["Comparison", "exists"]],
])("%s can be undone, and is gone after the next edit", async (_, value, [label, choice]) => {
  const op = Array.isArray(value) ? "in" : "==";
  const rule = setAt(RULE, ["pattern", "where"], { kind: "cmp", field: "f", op, value });
  const { user } = await openRule(rule);
  await user.selectOptions(screen.getByLabelText(label!), choice!);
  expect(at("where", "value")).not.toEqual(value);
  await user.click(button("Undo the change"));
  expect(at("where")).toEqual({ kind: "cmp", field: "f", op, value });
  await user.click(button("Redo"));
  await user.type(screen.getByLabelText("Field"), "x");
  expect(screen.queryByRole("button", { name: /Undo|Redo/ })).toBeNull();
});

test("the type of a value in a list can be undone", async () => {
  const where = { kind: "cmp", field: "f", op: "in", value: ["a", "b"] };
  const { user } = await openRule(setAt(RULE, ["pattern", "where"], where));
  const second = () => screen.getAllByLabelText("Type of value")[1]!;
  await user.selectOptions(second(), "number");
  expect(at("where", "value")).toEqual(["a", 0]);
  await user.selectOptions(second(), "text");
  expect(at("where", "value")).toEqual(["a", "b"]);
});

// the arrow keys on a closed list choose every option on the way
test("options that are only passed by do not change the result", async () => {
  const { user } = await openRule(RULE);
  const choose = async (label: string, ...choices: string[]) => {
    for (const choice of choices) await user.selectOptions(screen.getByLabelText(label), choice);
  };
  await choose("Raise an alert for", "sequence", "window", "all_of");
  expect(at()).toEqual({ kind: "all_of", items: [RULE.pattern], within_ms: null });
  await user.click(button("Undo the change"));
  expect(loadDraft()).toEqual(RULE);

  await choose("Raise an alert for", "sequence", "window", "event");
  expect(loadDraft()).toEqual(RULE);
  expect(screen.queryByRole("button", { name: "Undo the change" })).toBeNull();

  await choose("Comparison", "between", "in", "exists", "==");
  expect(at("where")).toMatchObject({ op: "==", value: 80 });
  await choose("Type of value", "boolean", "text");
  expect(at("where", "value")).toBe("80");
});

test("the comparison of a window and the repetitions of a step come back too", async () => {
  const quantifier = { min: 7, max: 7, greedy: true, until: null };
  const steps = setAt(withPattern(sequence("a", "b")), ["pattern", "steps", 1, "quantifier"], quantifier);
  const { user, unmount } = await openRule(steps);
  const times = () => block("pattern.steps.1").getByLabelText("How many times");
  await user.selectOptions(times(), "atLeast");
  await user.selectOptions(times(), "between");
  await user.selectOptions(times(), "exactly");
  expect(at("steps", 1, "quantifier")).toEqual(quantifier);
  unmount();
  freshTab();

  const second = await openRule(withPattern({ ...newNode("window"), op: "between", value: [3, 9] }));
  await second.user.selectOptions(screen.getByLabelText("Comparison"), ">");
  expect(at("value")).toBe(3);
  await second.user.click(button("Undo the change"));
  expect(at("value")).toEqual([3, 9]);
});

test("a number with a comma that can mean two things is not guessed", async () => {
  const { user } = await openRule(RULE);
  const value = screen.getByLabelText("Value");
  await user.clear(value);
  await user.type(value, "1,250");
  expect(screen.getByRole("alert").textContent).toMatch(/1250.*1\.250/);
  expect(at("where", "value")).toBe(80); // and not the 1.25 on the way
  await user.type(value, "5");
  expect(String(at("where", "value"))).toBe("1.2505");
  await user.clear(value);
  await user.type(value, "0,125");
  expect(at("where", "value")).toBe(0.125);
});

test("a rule is not saved while a number is not finished", async () => {
  const { user, sent } = await openRule(RULE);
  const value = screen.getByLabelText("Value");
  await user.clear(value);
  await user.click(button("Save and activate"));
  expect(sent("PUT", "/v2/rules/hot")).toHaveLength(0);
  expect(document.activeElement).toBe(value);
  expect(value).toHaveProperty("value", "");
  await user.type(value, "90");
  await user.click(button("Save and activate"));
  expect(sent("PUT", "/v2/rules/hot")).toHaveLength(1);
});

test("a condition can refer to the steps before it", async () => {
  const pattern = setAt(withPattern(sequence("a", "b")), ["pattern", "steps", 0, "event", "alias"], "first");
  const { user } = await openRule(pattern);
  await user.click(block("pattern.steps.1").getByRole("button", { name: "Add a condition" }));
  const condition = block("pattern.steps.1.event.where");
  await user.type(condition.getByLabelText("Field"), "ip");
  await user.selectOptions(condition.getByLabelText("Type of value"), "ref");
  expect(at("steps", 1, "event", "where", "value")).toEqual({ ref: "first.ip" });
  await user.click(block("pattern.steps.0").getByRole("button", { name: "Add a condition" }));
  const types = [...(block("pattern.steps.0").getByLabelText("Type of value") as HTMLSelectElement).options];
  expect(types.map((o) => o.value)).toEqual(["text", "number", "boolean"]);
});

test("conditions are grouped, negated and removed without empty groups", async () => {
  const { user } = await openRule(RULE);
  await user.click(button("Add another condition"));
  expect(at("where", "kind")).toBe("and");
  await user.selectOptions(screen.getByLabelText("Group"), "or");
  expect(at("where", "kind")).toBe("or");
  await user.click(block("pattern.where.items.1").getByRole("button", { name: /More actions/ }));
  await user.click(button(/Turn into/));
  expect(at("where", "items", 1, "kind")).toBe("not");
  await user.click(block("pattern.where.items.1.item").getByRole("button", { name: "Remove this condition" }));
  expect(at("where", "items")).toHaveLength(1);
  await user.click(block("pattern.where.items.0").getByRole("button", { name: "Remove this condition" }));
  expect(at("where")).toBeNull();
});

test("the menu closes with Escape and gives the focus back", async () => {
  const { user } = await openRule(RULE);
  const more = button(/More actions/);
  await user.click(more);
  await user.tab();
  await user.keyboard("{Escape}");
  expect(screen.queryByRole("button", { name: /Turn into/ })).toBeNull();
  expect(document.activeElement).toBe(more);
});

test("line breaks in a text are not lost by an edit next to them", async () => {
  const text = "one\ntwo";
  const rule = { ...setAt(RULE, ["pattern", "where", "value"], text), description: text };
  await openRule(rule);
  for (const box of screen.getAllByDisplayValue(/one\s+two/)) {
    fireEvent.change(box, { target: { value: `${(box as HTMLTextAreaElement).value}!` } });
  }
  expect(at("where", "value")).toBe("one\ntwo!");
  expect(loadDraft()?.description).toBe("one\ntwo!");
});

test("tags and fields are added with Enter or a comma, once each", async () => {
  const { user } = await openRule(RULE);
  await user.type(screen.getByLabelText("Look at each one separately"), "room, room,floor{Enter}");
  expect(loadDraft()?.partition_by).toEqual(["sensor_id", "room", "floor"]);
  await user.click(button("Remove sensor_id"));
  expect(loadDraft()?.partition_by).toEqual(["room", "floor"]);
});

test("the id follows the name until the user writes one", async () => {
  const { user } = await openApp("#/rules/new");
  await user.click(button(/Empty rule/));
  await user.type(screen.getByLabelText("Name"), "¡Día 1!");
  expect(loadDraft()?.id).toBe("dia-1");
  await user.type(screen.getByLabelText("Id"), "x");
  await user.type(screen.getByLabelText("Name"), " más");
  expect(loadDraft()?.id).toBe("dia-1x");
});

test("every pattern can become every other kind, and keeps what fits", () => {
  for (const [id, rule] of Object.entries(fixtures())) {
    for (const kind of PATTERN_KINDS) {
      const next = convert(rule, ["pattern"], kind);
      expect(next.pattern.kind, `${id} ${kind}`).toBe(kind);
      expect(isRule(next), `${id} ${kind}`).toBe(true);
    }
  }
  const event = RULE.pattern as Extract<PatternNode, { kind: "event" }>;
  const wrapped = convert(RULE, ["pattern"], "sequence");
  expect(convert(wrapped, ["pattern"], "event")).toEqual(RULE);
  expect(convert(RULE, ["pattern"], "window").pattern).toMatchObject({ stream: "sensors", where: event.where });
  const group = convert(convert(RULE, ["pattern"], "all_of"), ["pattern"], "any_of");
  expect(group.pattern).toEqual({ kind: "any_of", items: [event] });
});

test("a window alerts when it closes, a sliding one at every event", async () => {
  const { user } = await openRule(withPattern(newNode("window")));
  expect(at("emit")).toBe("on_close");
  await user.selectOptions(screen.getByLabelText("Alerts"), "every_event");
  expect(at("emit")).toBe("every_event");
  await user.selectOptions(screen.getByLabelText("Kind of window"), "sliding");
  expect([at("emit"), screen.queryByLabelText("Alerts")]).toEqual(["every_event", null]);
  await user.selectOptions(screen.getByLabelText("Kind of window"), "session");
  expect(at("emit")).toBe("on_close");
  expect(isRule(loadDraft())).toBe(true);
});

test("a window offers only the comparisons that the server takes for a number", async () => {
  await openRule(withPattern(newNode("window")));
  const options = within(screen.getByLabelText("Comparison")).getAllByRole("option");
  expect(options.map((o) => (o as HTMLOptionElement).value)).toEqual([...WINDOW_OPS]);
});
