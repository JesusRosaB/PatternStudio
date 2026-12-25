/** Short texts for the parts of a rule. The full explanation comes from the server (`/v2/explain`). */
import { toJson } from "../api/json";
import type { T } from "../i18n";
import {
  type Cmp,
  type EventNode,
  isRef,
  type Num,
  type Op,
  type PatternNode,
  type Predicate,
  type Step,
  type WindowNode,
} from "./model";

const UNITS: [string, number][] = [
  ["d", 86_400_000],
  ["h", 3_600_000],
  ["min", 60_000],
  ["s", 1000],
  ["ms", 1],
];

/** `90000` is "1 min 30 s". What is not a usual number of milliseconds is shown as it is. */
export function duration(ms: Num): string {
  let rest = Number(String(ms)); // Number(ms) throws for a LosslessNumber such as 1e400
  if (!Number.isSafeInteger(rest) || rest < 1000) return `${ms} ms`;
  const parts: string[] = [];
  for (const [unit, size] of UNITS) {
    if (rest >= size) parts.push(`${Math.floor(rest / size)} ${unit}`);
    rest %= size;
  }
  return parts.join(" ");
}

/** A value with the digits it has in the rule. Texts have quotes, references do not. */
export function describeValue(value: Cmp["value"]): string {
  if (isRef(value)) return value.ref;
  if (Array.isArray(value) && value.length > 0) return value.map((v) => toJson(v)).join(", ");
  return toJson(value);
}

const SYMBOLS: Partial<Record<Op, string>> = {
  ">=": "≥",
  "<=": "≤",
  "==": "=",
  "!=": "≠",
};

function comparison(t: T, subject: string, op: Op, value: Cmp["value"]): string {
  switch (op) {
    case ">":
    case "<":
    case ">=":
    case "<=":
    case "==":
    case "!=":
      return `${subject} ${SYMBOLS[op] ?? op} ${describeValue(value)}`;
    case "exists":
      return `${subject} ${t("op.exists")}`;
    case "between":
      if (Array.isArray(value) && value.length === 2) {
        const [low, high] = value.map((v) => toJson(v));
        return `${subject} ${t("op.between")} ${low} ${t("rule.and")} ${high}`;
      }
  }
  return `${subject} ${t(`op.${op}`)} ${describeValue(value)}`;
}

/** Without the groups of one condition around it: they do not change what it means. */
function unwrap(predicate: Predicate): Predicate {
  let inner = predicate;
  while ((inner.kind === "and" || inner.kind === "or") && inner.items.length === 1) {
    inner = inner.items[0]!;
  }
  return inner;
}

export function describePredicate(t: T, predicate: Predicate): string {
  switch (predicate.kind) {
    case "cmp":
      return comparison(t, predicate.field, predicate.op, predicate.value);
    case "not":
      return `${t("rule.not")} (${describePredicate(t, predicate.item)})`;
    case "and":
    case "or":
      return predicate.items
        .map(unwrap)
        .map((item) => {
          const text = describePredicate(t, item);
          const joined = (item.kind === "and" || item.kind === "or") && item.items.length > 1;
          return joined && predicate.items.length > 1 ? `(${text})` : text;
        })
        .join(` ${t(`rule.${predicate.kind}`)} `);
  }
}

const join = (parts: string[]) => parts.filter((part) => part !== "").join(" · ");
const where = (t: T, node: EventNode | WindowNode) => (node.where ? describePredicate(t, node.where) : "");

export function describeEvent(t: T, node: EventNode): string {
  const stream = node.stream ?? "default";
  return join([node.alias ? `${stream} (${node.alias})` : stream, where(t, node)]);
}

/** How often a step repeats; "" for once. */
function repetition(t: T, step: Step): string {
  const { min = 1, max = 1, greedy = true, until } = step.quantifier ?? {};
  const [low, high] = [String(min), max === null ? null : String(max)];
  if (low === "1" && high === "1") return "";
  const parts = [
    high === null
      ? t("rule.timesOrMore", { n: low })
      : t("rule.times", { n: low === high ? low : `${low}–${high}` }),
  ];
  if (high !== "1") {
    // the rest is about the next repetitions, if there can be any
    if (step.contiguity === "strict") parts.push(t("rule.inARow"));
    if (step.contiguity === "any") parts.push(t("contiguity.any"));
    if (!greedy) parts.push(t("rule.asFew"));
    if (until) parts.push(t("rule.until", { condition: describePredicate(t, until) }));
  }
  return parts.join(", ");
}

/** A forbidden step says so itself. */
export function describeStep(t: T, step: Step): string {
  const event = describeEvent(t, step.event);
  if (step.mode === "not") return t("rule.no", { event });
  return join([event, repetition(t, step)]);
}

function describeWindow(t: T, node: WindowNode): string {
  const { type, size_ms, gap_ms } = node.window;
  const length = type === "session" ? gap_ms : size_ms;
  const size = length === null || length === undefined ? "?" : duration(length);
  return join([
    comparison(t, t("rule.aggregate", { agg: t(`agg.${node.agg}`), field: node.field }), node.op, node.value),
    node.stream ?? "default",
    where(t, node),
    t(`window.${type}`, { size }),
  ]);
}

/** One line for a node. For a group it does not say what is inside. */
export function describeNode(t: T, node: PatternNode): string {
  switch (node.kind) {
    case "event":
      return describeEvent(t, node);
    case "window":
      return describeWindow(t, node);
    case "any_of":
      return t("group.any_of");
    case "sequence":
    case "all_of": {
      const limit = node.within_ms;
      const within = limit === null || limit === undefined ? "" : t("rule.within", { time: duration(limit) });
      return join([t(`group.${node.kind}`), within]);
    }
  }
}

/** A whole pattern in one line, with what is inside its groups. */
export function describePattern(t: T, node: PatternNode): string {
  switch (node.kind) {
    case "sequence": {
      const limit = node.within_ms;
      const steps = node.steps.map((s) => describeStep(t, s)).join(" → ");
      return limit === null || limit === undefined ? steps : `${steps} (${t("rule.within", { time: duration(limit) })})`;
    }
    case "all_of":
    case "any_of":
      return `${describeNode(t, node)}: ${node.items.map((n) => describePattern(t, n)).join(" | ")}`;
    default:
      return describeNode(t, node);
  }
}
