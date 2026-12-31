/**
 * Edits of a rule. Each returns a new rule and shares the parts that did not change with the old
 * one, which it never touches. They throw a `RangeError` for a place that does not exist or cannot
 * hold the part. They do not validate: the result may be a rule that the server refuses.
 */
import {
  type AllOf,
  type And,
  type AnyOf,
  type Cmp,
  type EventNode,
  isObject,
  type Not,
  type Or,
  PATTERN_KINDS,
  type Path,
  type PatternKind,
  type PatternNode,
  type Predicate,
  PREDICATE_KINDS,
  type PredicateKind,
  type Rule,
  type SequenceNode,
  type Step,
  type WindowNode,
} from "./model";

type NodeOf<K extends PatternKind | PredicateKind> = Extract<PatternNode | Predicate, { kind: K }>;

const isPatternKind = (kind: unknown): kind is PatternKind =>
  (PATTERN_KINDS as readonly unknown[]).includes(kind);
const isPredicateKind = (kind: unknown): kind is PredicateKind =>
  (PREDICATE_KINDS as readonly unknown[]).includes(kind);

function fail(path: Path, why: string): never {
  throw new RangeError(`${path.join(".") || "the rule"}: ${why}`);
}

/** Whether a list or an object has something at `key`; the `length` of a list is no place in it. */
const holds = (value: object, key: string | number) =>
  Object.hasOwn(value, key) && !(Array.isArray(value) && key === "length");

/** The value at `path`, or `undefined` if there is none. */
export function getAt(rule: Rule, path: Path): unknown {
  let value: unknown = rule;
  for (const key of path) {
    if (!(Array.isArray(value) || isObject(value)) || !holds(value, key)) return undefined;
    value = (value as Record<string | number, unknown>)[key];
  }
  return value;
}

/** Puts `value` at `path`. `undefined` takes a field out of its object. */
export function setAt(rule: Rule, path: Path, value: unknown): Rule {
  const set = (target: unknown, depth: number): unknown => {
    if (depth === path.length) return value;
    const key = path[depth]!;
    if (Array.isArray(target)) {
      if (!holds(target, key)) fail(path, "no such item");
      const item = set(target[key as number], depth + 1);
      if (item === undefined) fail(path, "a list has no empty places");
      return target.with(Number(key), item);
    }
    if (!isObject(target)) fail(path, "no such part");
    const item = set(Object.hasOwn(target, key) ? target[key] : undefined, depth + 1);
    if (item !== undefined) return { ...target, [key]: item };
    const { [key]: _, ...others } = target;
    return others;
  };
  return set(rule, 0) as Rule;
}

export function newPredicate<K extends PredicateKind>(kind: K): NodeOf<K>;
export function newPredicate(kind: PredicateKind): Predicate {
  switch (kind) {
    case "cmp":
      return { kind, field: "", op: "==", value: "" } satisfies Cmp;
    case "and":
      return { kind, items: [newPredicate("cmp")] } satisfies And;
    case "or":
      return { kind, items: [newPredicate("cmp")] } satisfies Or;
    case "not":
      return { kind, item: newPredicate("cmp") } satisfies Not;
  }
}

const newStep = (event: EventNode = newNode("event")): Step => ({
  event,
  mode: "match",
  contiguity: "relaxed",
  quantifier: null,
});

/** A node with every field set. Groups start with one event, because the server refuses empty ones. */
export function newNode<K extends PatternKind>(kind: K): NodeOf<K>;
export function newNode(kind: PatternKind): PatternNode {
  switch (kind) {
    case "event":
      return { kind, stream: "default", alias: null, where: null } satisfies EventNode;
    case "sequence":
      return { kind, steps: [newStep()], within_ms: null } satisfies SequenceNode;
    case "window":
      return {
        kind,
        stream: "default",
        where: null,
        window: { type: "tumbling", size_ms: 60_000, gap_ms: null },
        field: "",
        agg: "avg",
        op: ">",
        value: 0,
        emit: "on_close",
      } satisfies WindowNode;
    case "all_of":
      return { kind, items: [newNode("event")], within_ms: null } satisfies AllOf;
    case "any_of":
      return { kind, items: [newNode("event")] } satisfies AnyOf;
  }
}

/** The rule an empty editor starts with: any event. The server refuses it until it has an `id`. */
export function newRule(): Rule {
  return {
    ir_version: 3,
    id: "",
    name: "",
    description: "",
    severity: "info",
    enabled: true,
    tags: [],
    pattern: newNode("event"),
    partition_by: [],
    time_semantics: "processing",
    allowed_lateness_ms: 0,
    skip: "skip_past_last",
    cooldown_ms: 0,
  };
}

/**
 * Adds a new part at the end of the node at `path`: a step to a sequence (only events), a pattern to
 * `all_of` or `any_of`, a condition to `and` or `or`. A condition added to an event or a window
 * becomes its `where`, or is joined with the one it has by `and`.
 */
export function addChild(rule: Rule, path: Path, kind: PatternKind | PredicateKind): Rule {
  const parent = getAt(rule, path) as PatternNode | Predicate | undefined;
  const append = (list: string, items: unknown[], item: unknown) =>
    setAt(rule, [...path, list], [...items, item]);

  if (isPatternKind(kind)) {
    if (parent?.kind === "sequence" && kind === "event") {
      return append("steps", parent.steps, newStep());
    }
    if (parent?.kind === "all_of" || parent?.kind === "any_of") {
      return append("items", parent.items, newNode(kind));
    }
  } else {
    const item = newPredicate(kind);
    if (parent?.kind === "and" || parent?.kind === "or") return append("items", parent.items, item);
    if (parent?.kind === "event" || parent?.kind === "window") {
      const { where } = parent;
      const joined =
        where?.kind === "and"
          ? { ...where, items: [...where.items, item] }
          : where
            ? { kind: "and", items: [where, item] }
            : item;
      return setAt(rule, [...path, "where"], joined);
    }
  }
  return fail(path, `cannot hold ${kind}`);
}

const OPTIONAL = ["where", "until", "quantifier", "alias", "within_ms"];
const ONLY_CONTENT = ["item", "event"]; // of a `not` and of a step, which cannot be empty

/**
 * Removes an item of a list, or sets an optional part to `null`. The condition inside a `not` and the
 * event of a step take the `not` or the step with them. The last item of a list can be removed too.
 */
export function removeAt(rule: Rule, path: Path): Rule {
  const key = path.at(-1);
  const holder = path.slice(0, -1);
  const parent = getAt(rule, holder);
  if (Array.isArray(parent)) {
    if (!holds(parent, key!)) fail(path, "no such item");
    return setAt(rule, holder, parent.toSpliced(Number(key), 1));
  }
  if (isObject(parent) && typeof key === "string") {
    if (OPTIONAL.includes(key)) return setAt(rule, path, null);
    if (ONLY_CONTENT.includes(key)) return removeAt(rule, holder);
  }
  return fail(path, "cannot be removed");
}

/** Moves an item of a list by `delta` places. The same rule if there is no such place. */
export function move(rule: Rule, path: Path, delta: number): Rule {
  const from = Number(path.at(-1));
  const holder = path.slice(0, -1);
  const list = getAt(rule, holder);
  if (!Array.isArray(list) || !Object.hasOwn(list, from)) return fail(path, "not an item of a list");
  const to = from + delta;
  if (!Object.hasOwn(list, to)) return rule;
  return setAt(rule, holder, list.toSpliced(from, 1).toSpliced(to, 0, list[from]));
}

/**
 * Puts the node at `path` inside a new one: a condition into `and`, `or` or `not`; a pattern into
 * `all_of` or `any_of`; an event into a `sequence`.
 */
export function wrap(rule: Rule, path: Path, kind: PatternKind | PredicateKind): Rule {
  const node = getAt(rule, path) as PatternNode | Predicate | undefined;
  const inStep = path.at(-1) === "event"; // a step holds an event and nothing else
  if (isPredicateKind(node?.kind)) {
    if (kind === "and" || kind === "or") return setAt(rule, path, { kind, items: [node] });
    if (kind === "not") return setAt(rule, path, { kind, item: node });
  } else if (isPatternKind(node?.kind) && !inStep) {
    if (kind === "all_of" || kind === "any_of") {
      return setAt(rule, path, { ...newNode(kind), items: [node] });
    }
    if (kind === "sequence" && node?.kind === "event") {
      return setAt(rule, path, { ...newNode(kind), steps: [newStep(node)] });
    }
  }
  return fail(path, `cannot be put into ${kind}`);
}
