/** Edits that only the blocks need, on top of `rule/edit.ts`. */
import { isNumeric } from "../../api/json";
import { getAt, newNode, removeAt, setAt, wrap } from "../../rule/edit";
import {
  type Cmp,
  isRef,
  type Op,
  type Path,
  type PatternKind,
  type PatternNode,
  type Quantifier,
  type Rule,
  type Step,
  type WindowNode,
} from "../../rule/model";
import { parseNumber } from "./inputs";

/** Names of the earlier steps that the condition at `path` can refer to. */
export function aliasesAt(rule: Rule, path: Path): string[] {
  const at = path.lastIndexOf("steps");
  if (at < 0) return [];
  const steps = getAt(rule, path.slice(0, at + 1)) as Step[];
  return steps.slice(0, Number(path[at + 1])).flatMap(({ event }) => (event.alias ? [event.alias] : []));
}

const plain = ({ mode = "match", quantifier }: Step) => mode === "match" && !quantifier;

/** Turns the pattern at `path` into another kind, and keeps what the new kind can hold. */
export function convert(rule: Rule, path: Path, kind: PatternKind): Rule {
  const node = getAt(rule, path) as PatternNode;
  if (node.kind === kind) return rule;
  const put = (next: PatternNode) => setAt(rule, path, next);
  if ((node.kind === "event" && kind === "window") || (node.kind === "window" && kind === "event")) {
    const { stream = "default", where = null } = node;
    return put({ ...newNode(kind), stream, where });
  }
  if (node.kind === "sequence" && kind === "event") {
    const [first, ...others] = node.steps;
    if (first && others.length === 0 && plain(first)) return put(first.event);
  }
  if (node.kind === "all_of" || node.kind === "any_of") {
    if (kind === "all_of" || kind === "any_of") return put({ ...newNode(kind), items: node.items });
    const [first, ...others] = node.items;
    if (first && others.length === 0) return convert(put(first), path, kind);
    if (kind === "sequence" && node.items.every((item) => item.kind === "event")) {
      const steps = node.items.map((event) => ({ ...newNode("sequence").steps[0]!, event }));
      return put({ ...newNode("sequence"), steps, within_ms: ("within_ms" in node && node.within_ms) || null });
    }
  }
  if (kind === "all_of" || kind === "any_of" || (kind === "sequence" && node.kind === "event")) {
    return wrap(rule, path, kind);
  }
  return put(newNode(kind));
}

/** Removes a condition, and the group or the `not` that would be empty without it. */
export function removeCondition(rule: Rule, path: Path): Rule {
  const list = getAt(rule, path.slice(0, -1));
  if (Array.isArray(list) && list.length === 1) return removeCondition(rule, path.slice(0, -2));
  if (path.at(-1) === "item") return removeCondition(rule, path.slice(0, -1));
  return removeAt(rule, path);
}

const TEXT_OPS: readonly Op[] = ["starts_with", "ends_with", "regex", "contains"];
const ORDER_OPS: readonly Op[] = [">", "<", ">=", "<="];

/** The value that goes with another operator, as near as possible to the old one. */
export function valueFor(op: Op, old: Cmp["value"]): Cmp["value"] {
  if (op === "exists") return null;
  if (isRef(old)) return op === "regex" ? "" : old;
  const one = Array.isArray(old) ? old[0] : old;
  const number = isNumeric(one) ? one : (parseNumber(String(one ?? "")) ?? 0);
  if (op === "between") {
    if (Array.isArray(old) && old.length === 2 && old.every(isNumeric)) return old;
    return [number, number];
  }
  if (op === "in") return Array.isArray(old) ? old : [old ?? ""];
  if (ORDER_OPS.includes(op)) return number;
  if (TEXT_OPS.includes(op)) return typeof one === "string" ? one : isNumeric(one) ? String(one) : "";
  return one ?? "";
}

/** Another operator for the comparison or the window at `path`, with a value that suits it. */
export function withOp(rule: Rule, path: Path, op: Op): Rule {
  const node = getAt(rule, path) as Cmp | WindowNode;
  return node.op === op ? rule : setAt(rule, path, { ...node, op, value: valueFor(op, node.value) });
}

export type Times = "once" | "optional" | "exactly" | "atLeast" | "between";

export function timesOf(q: Quantifier | null | undefined): Times {
  const { min = 1, max = 1 } = q ?? {};
  if (max === null) return "atLeast";
  if (String(max) === "1" && String(min) === "1") return "once";
  if (String(max) === "1" && String(min) === "0") return "optional";
  return String(min) === String(max) ? "exactly" : "between";
}

/** The parts the blocks do not edit (`greedy`, `until`) stay. */
export function withTimes(old: Quantifier | null | undefined, times: Times): Quantifier | null {
  const [min, max] = {
    once: [1, 1],
    optional: [0, 1],
    exactly: [3, 3],
    atLeast: [3, null],
    between: [2, 5],
  }[times] as [number, number | null];
  if (times === "once" && !old?.until && (old?.greedy ?? true)) return null;
  return { greedy: true, until: null, ...old, min, max };
}

/** A forbidden step has no name and no repetitions. */
export function forbid(step: Step): Step {
  return { ...step, mode: "not", quantifier: null, event: { ...step.event, alias: null } };
}
