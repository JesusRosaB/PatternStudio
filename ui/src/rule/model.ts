/**
 * The rule format 3, field for field as in `patternstudio/ir/models.py`. Fields with a default
 * may be missing in a rule that a person wrote; the API returns all of them. The server also takes a
 * rule of format 2 (2.x) and upgrades it; the console writes format 3 only.
 */
import { isNumeric, type LosslessNumber } from "../api/json";

export const OPS = [
  ">", "<", ">=", "<=", "==", "!=", "between", "in", "contains",
  "starts_with", "ends_with", "regex", "exists",
] as const;
/** The operators that can compare the aggregate of a window, a number; the server refuses the others. */
export const WINDOW_OPS = [">", "<", ">=", "<=", "==", "!=", "between"] as const;
export const AGGREGATORS = [
  "avg", "sum", "max", "min", "count", "stddev", "variance",
  "p50", "p90", "p95", "p99", "rate", "delta", "first", "last", "distinct_count",
] as const;
export const STEP_MODES = ["match", "not"] as const;
export const CONTIGUITIES = ["strict", "relaxed", "any"] as const;
export const WINDOW_TYPES = ["tumbling", "sliding", "session"] as const;
export const EMITS = ["on_close", "every_event"] as const;
export const SEVERITIES = ["info", "warning", "critical"] as const;
export const TIME_SEMANTICS = ["processing", "event"] as const;
export const SKIPS = ["no_skip", "skip_past_last", "skip_to_next"] as const;
export const PATTERN_KINDS = ["event", "sequence", "window", "all_of", "any_of"] as const;
export const PREDICATE_KINDS = ["cmp", "and", "or", "not"] as const;

export type Op = (typeof OPS)[number];
export type WindowOp = (typeof WINDOW_OPS)[number];
export type Aggregator = (typeof AGGREGATORS)[number];
export type StepMode = (typeof STEP_MODES)[number];
export type Contiguity = (typeof CONTIGUITIES)[number];
export type WindowType = (typeof WINDOW_TYPES)[number];
export type Emit = (typeof EMITS)[number];
export type Severity = (typeof SEVERITIES)[number];
export type TimeSemantics = (typeof TIME_SEMANTICS)[number];
export type Skip = (typeof SKIPS)[number];
export type PatternKind = (typeof PATTERN_KINDS)[number];
export type PredicateKind = (typeof PREDICATE_KINDS)[number];

/** A number as `parseJson` gives it: show with `String(n)`. */
export type Num = number | LosslessNumber;
export type Json = null | boolean | string | Num | Json[] | { [key: string]: Json };

/** The place of a part inside a rule, such as `["pattern", "steps", 0]`. */
export type Path = (string | number)[];

/** "alias.field" of an earlier step */
export interface Ref {
  ref: string;
}

export interface Cmp {
  kind: "cmp";
  field: string;
  op: Op;
  value?: Ref | Json;
}

export interface And {
  kind: "and";
  items: Predicate[];
}

export interface Or {
  kind: "or";
  items: Predicate[];
}

export interface Not {
  kind: "not";
  item: Predicate;
}

export type Predicate = Cmp | And | Or | Not;

export interface EventNode {
  kind: "event";
  stream?: string;
  alias?: string | null;
  where?: Predicate | null;
}

export interface Quantifier {
  min?: Num;
  /** `null`: no limit. Missing: 1. */
  max?: Num | null;
  greedy?: boolean;
  until?: Predicate | null;
  /** Of a repetition without `max`: how many events one run may hold. `null`: the server default. */
  max_run_events?: Num | null;
}

export interface Step {
  event: EventNode;
  mode?: StepMode;
  contiguity?: Contiguity;
  quantifier?: Quantifier | null;
}

export interface SequenceNode {
  kind: "sequence";
  steps: Step[];
  within_ms?: Num | null;
}

export interface WindowSpec {
  type: WindowType;
  size_ms?: Num | null;
  gap_ms?: Num | null;
}

export interface WindowNode {
  kind: "window";
  stream?: string;
  where?: Predicate | null;
  window: WindowSpec;
  field: string;
  agg: Aggregator;
  op: WindowOp;
  value: Json;
  /** When it alerts: once when the window closes, or at every event. A sliding window has only `every_event`. */
  emit?: Emit;
}

export interface AllOf {
  kind: "all_of";
  items: PatternNode[];
  within_ms?: Num | null;
}

export interface AnyOf {
  kind: "any_of";
  items: PatternNode[];
}

export type PatternNode = EventNode | SequenceNode | WindowNode | AllOf | AnyOf;

export interface Rule {
  ir_version: 3;
  id: string;
  name: string;
  description?: string;
  severity?: Severity;
  enabled?: boolean;
  tags?: string[];
  pattern: PatternNode;
  partition_by?: string[];
  time_semantics?: TimeSemantics;
  allowed_lateness_ms?: Num;
  skip?: Skip;
  cooldown_ms?: Num;
}

type Check = (value: unknown) => boolean;

/** An object of JSON: not a list, not null and not a `LosslessNumber`. */
export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value) && !isNumeric(value);
}

/** As the server does: an object with more keys than `ref` is a plain value. */
export function isRef(value: unknown): value is Ref {
  return isObject(value) && typeof value.ref === "string" && Object.keys(value).length === 1;
}

const isString: Check = (v) => typeof v === "string";
const isBoolean: Check = (v) => typeof v === "boolean";
const isPresent: Check = (v) => v !== undefined;
const oneOf = (choices: readonly unknown[]): Check => (v) => choices.includes(v);
const listOf = (check: Check): Check => (v) => Array.isArray(v) && v.every(check);
const missingOr = (check: Check): Check => (v) => v === undefined || check(v);
const nullOr = (check: Check): Check => (v) => v === undefined || v === null || check(v);
const shape = (fields: Record<string, Check>): Check => (v) =>
  isObject(v) && Object.entries(fields).every(([name, check]) => check(v[name]));

function byKind(checks: Record<string, Check>): Check {
  return (v) =>
    isObject(v) && typeof v.kind === "string" && Object.hasOwn(checks, v.kind) && checks[v.kind]!(v);
}

const isPredicate: Check = (v) => predicate(v); // the checks below refer to themselves
const isPattern: Check = (v) => pattern(v);

const predicate = byKind({
  cmp: shape({ field: isString, op: oneOf(OPS) }),
  and: shape({ items: listOf(isPredicate) }),
  or: shape({ items: listOf(isPredicate) }),
  not: shape({ item: isPredicate }),
});

const event = shape({
  kind: oneOf(["event"]),
  stream: missingOr(isString),
  alias: nullOr(isString),
  where: nullOr(isPredicate),
});

const step = shape({
  event,
  mode: missingOr(oneOf(STEP_MODES)),
  contiguity: missingOr(oneOf(CONTIGUITIES)),
  quantifier: nullOr(
    shape({
      min: missingOr(isNumeric),
      max: nullOr(isNumeric),
      greedy: missingOr(isBoolean),
      until: nullOr(isPredicate),
      max_run_events: nullOr(isNumeric),
    }),
  ),
});

const pattern = byKind({
  event,
  sequence: shape({ steps: listOf(step), within_ms: nullOr(isNumeric) }),
  window: shape({
    stream: missingOr(isString),
    where: nullOr(isPredicate),
    window: shape({
      type: oneOf(WINDOW_TYPES),
      size_ms: nullOr(isNumeric),
      gap_ms: nullOr(isNumeric),
    }),
    field: isString,
    agg: oneOf(AGGREGATORS),
    op: oneOf(WINDOW_OPS),
    value: isPresent,
    emit: missingOr(oneOf(EMITS)),
  }),
  all_of: shape({ items: listOf(isPattern), within_ms: nullOr(isNumeric) }),
  any_of: shape({ items: listOf(isPattern) }),
});

const rule = shape({
  ir_version: oneOf([3]),
  id: isString,
  name: isString,
  description: missingOr(isString),
  severity: missingOr(oneOf(SEVERITIES)),
  enabled: missingOr(isBoolean),
  tags: missingOr(listOf(isString)),
  pattern: isPattern,
  partition_by: missingOr(listOf(isString)),
  time_semantics: missingOr(oneOf(TIME_SEMANTICS)),
  allowed_lateness_ms: missingOr(isNumeric),
  skip: missingOr(oneOf(SKIPS)),
  cooldown_ms: missingOr(isNumeric),
});

/**
 * Whether a document has the types of a rule, so that it can be shown and edited. This is not
 * validation: only the server knows if the rule is valid, and it also refuses unknown fields.
 *
 * In one way it is stricter than the server, which converts some values of another type: it takes
 * `"5"` for a number and `"yes"` or `1` for true. Those are refused here. The rules that the API returns are already converted.
 */
export function isRule(value: unknown): value is Rule {
  return rule(value);
}

const MAX_DEPTH = 64; // MAX_JSON_DEPTH in patternstudio/api/shape.py

function tooDeep(value: unknown): boolean {
  let level: unknown[] = [value];
  for (let depth = 0; level.length > 0; depth++) {
    if (depth > MAX_DEPTH) return true;
    level = level.flatMap((v) => (Array.isArray(v) ? v : isObject(v) ? Object.values(v) : []));
  }
  return false;
}

const mapped = (list: unknown[], change: (item: unknown) => unknown): unknown[] => {
  const next = list.map(change);
  return next.some((item, i) => item !== list[i]) ? next : list;
};

/** The server knows that a step holds an event, so its `kind` may be missing there. */
function withKinds(pattern: unknown): unknown {
  if (!isObject(pattern)) return pattern;
  const name = pattern.kind === "sequence" ? "steps" : "items";
  const list = pattern[name];
  if (!Array.isArray(list)) return pattern;
  const next = mapped(list, (item) => {
    if (name === "items") return withKinds(item);
    if (!isObject(item) || !isObject(item.event) || item.event.kind !== undefined) return item;
    return { ...item, event: { ...item.event, kind: "event" } };
  });
  return next === list ? pattern : { ...pattern, [name]: next };
}

/**
 * A document from outside (JSON of the user, storage, the server) as a rule that can be shown and
 * edited, or `null` if it is none. It fills in the `kind` of the event of a step. A document that
 * needs nothing is returned as it is.
 */
export function readRule(value: unknown): Rule | null {
  if (!isObject(value) || tooDeep(value)) return null;
  const pattern = withKinds(value.pattern);
  const complete = pattern === value.pattern ? value : { ...value, pattern };
  return isRule(complete) ? complete : null;
}
