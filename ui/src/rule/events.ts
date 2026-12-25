/**
 * Events to try a rule with: examples made from the rule, and the text that a user writes.
 *
 * An example is found by looking for a value that fulfils all conditions on a field, among values
 * taken from those conditions. The comparisons follow `patternstudio/engine/predicates.py`.
 */
import { isNumeric, parseJson, toJson } from "../api/json";
import {
  type Cmp,
  type EventNode,
  isObject,
  isRef,
  type Json,
  type Num,
  type PatternNode,
  type Predicate,
  type Rule,
  type SequenceNode,
  type Step,
  type WindowNode,
} from "./model";
import { regexSample } from "./regex";

type Event = { [field: string]: Json };
type Bindings = Record<string, Event>; // the last event of each earlier step

export interface Example {
  events: { stream: string; event: Event }[];
  /** False if the search found no events that match for certain. */
  sure: boolean;
}

/* --- the parts of a rule --- */

function eventsAndWindows(node: PatternNode): (EventNode | WindowNode)[] {
  switch (node.kind) {
    case "sequence":
      return node.steps.map((s) => s.event);
    case "all_of":
    case "any_of":
      return node.items.flatMap(eventsAndWindows);
    default:
      return [node];
  }
}

/** The streams that the rule reads, without repetitions. */
export function streamsOf(rule: Rule): string[] {
  return [...new Set(eventsAndWindows(rule.pattern).map((n) => n.stream ?? "default"))];
}

/** How long after the last event a rule knows that something did not happen. `null`: it does not
 * wait for that. */
export function waitOf(rule: Rule): number | null {
  const waits = (node: PatternNode): number[] => {
    if (node.kind === "all_of" || node.kind === "any_of") return node.items.flatMap(waits);
    if (node.kind !== "sequence" || node.steps.at(-1)?.mode !== "not") return [];
    return [Number(String(node.within_ms ?? 0))];
  };
  const found = waits(rule.pattern);
  const lateness = rule.time_semantics === "event" ? Number(String(rule.allowed_lateness_ms ?? 0)) : 0;
  return found.length === 0 ? null : Math.max(...found) + lateness;
}

/* --- comparisons --- */

const isWhole = (v: unknown) => typeof v === "boolean" || (isNumeric(v) && /^-?\d+$/.test(String(v)));

function toNumber(v: unknown): number {
  if (typeof v === "boolean") return Number(v);
  if (isNumeric(v)) return Number(String(v));
  return typeof v === "string" && v.trim() !== "" ? Number(v) : NaN;
}

function toText(v: unknown): string {
  if (typeof v === "string") return v;
  if (typeof v === "boolean") return v ? "True" : "False";
  return v === null ? "None" : toJson(v);
}

function finds(pattern: string, text: string): boolean {
  const [, flags = "", rest = ""] = /^(?:\(\?([a-z]+)\))?(.*)$/s.exec(pattern) ?? [];
  try {
    return new RegExp(rest.replaceAll("(?P<", "(?<"), flags.replace(/[^ims]/g, "")).test(text);
  } catch {
    return false;
  }
}

function compare(value: Json, op: Cmp["op"], target: Json): boolean {
  if (op === "exists") return true;
  if (op === "in") {
    return Array.isArray(target)
      ? target.some((item) => toText(item) === toText(value))
      : toText(target).includes(toText(value));
  }
  if (op === "contains") return toText(value).includes(toText(target));
  if (op === "starts_with") return toText(value).startsWith(toText(target));
  if (op === "ends_with") return toText(value).endsWith(toText(target));
  if (op === "regex") return finds(toText(target), toText(value));
  const a = toNumber(value);
  if (op === "between") {
    if (!Array.isArray(target) || target.length !== 2) return false;
    return toNumber(target[0]) <= a && a <= toNumber(target[1]);
  }
  const b = toNumber(target);
  if (op === "==" || op === "!=") {
    const exact =
      (typeof value === "string" && typeof target === "string") ||
      (isWhole(value) && isWhole(target)) ||
      Number.isNaN(a) ||
      Number.isNaN(b);
    const whole = (v: Json) => (typeof v === "boolean" ? String(Number(v)) : toText(v));
    const both = isWhole(value) && isWhole(target);
    const equal = both ? whole(value) === whole(target) : exact ? toText(value) === toText(target) : Math.abs(a - b) < 1e-9;
    return equal === (op === "==");
  }
  return op === ">" ? a > b : op === "<" ? a < b : op === ">=" ? a >= b : a <= b;
}

/* --- a value for a field --- */

interface Literal {
  field: string;
  op: Cmp["op"];
  /** `undefined`: it refers to something that is not there, so the comparison is false. */
  target: Json | undefined;
  want: boolean;
}

const NUMERIC_OPS: readonly string[] = [">", "<", ">=", "<=", "between"];
const NUMERIC_NAME = /amount|price|total|value|temp|count|qty|quantity|size|speed|pressure|load|cpu|memory|level|score|bytes/i;

/** A value that suits the name of a field: `user_id` is "user-1". */
function sample(field: string, n = 1, numeric = NUMERIC_NAME.test(field)): Json {
  if (numeric) return 10 * n;
  if (/(^|[._])ip$/i.test(field)) return `192.0.2.${n}`;
  return `${field.replace(/[._-]?id$/i, "") || field}-${n}`;
}

/** A tenth more or less, and at least 1 for a whole number. */
function around(n: number): number[] {
  const step = Number.isInteger(n) ? Math.max(1, Math.round(Math.abs(n) / 10)) : Math.abs(n) / 10;
  return [n + step, n - step].map((v) => Number(v.toPrecision(12)));
}

function numbersNear(targets: Json[]): Json[] {
  const known = targets.map(toNumber).filter(Number.isFinite).sort((a, b) => a - b);
  const between = known.slice(1).map((n, i) => {
    const middle = (known[i]! + n) / 2;
    return n - known[i]! >= 2 ? Math.round(middle) : Number(middle.toPrecision(12));
  });
  const quarters = known.slice(1).map((n, i) => Number((known[i]! + (n - known[i]!) / 4).toPrecision(12)));
  return [...between, ...quarters, ...known.flatMap(around), ...known];
}

/** Values worth trying, the most natural ones first; `undefined` is an event without the field. */
function candidates(field: string, literals: Literal[]): (Json | undefined)[] {
  const wanted = literals.filter((l) => l.want && l.target !== undefined);
  const targets = (...ops: string[]) => wanted.filter((l) => ops.includes(l.op)).map((l) => l.target!);
  const items = (list: Json[]) => list.flatMap((v) => (Array.isArray(v) ? v : [v]));
  const texts = (op: string) => targets(op).map(toText).join("");
  const all = items(literals.flatMap((l) => (l.target === undefined ? [] : [l.target])));
  const numeric = literals.some((l) => NUMERIC_OPS.includes(l.op)) || undefined;
  const text = texts("starts_with") + texts("contains") + texts("ends_with");
  return [
    ...items(targets("==", "in")),
    ...targets("regex").map((p) => regexSample(toText(p))),
    ...(text ? [text, `${texts("starts_with")}example${texts("contains")}${texts("ends_with")}`] : []),
    ...(numeric ? numbersNear(all) : []),
    ...[1, 2, 3].map((n) => sample(field, n, numeric)),
    "other",
    ...numbersNear(all),
    true,
    false,
    undefined,
  ];
}

const fulfils = (value: Json | undefined, { op, target, want }: Literal) =>
  (value !== undefined && value !== null && target !== undefined && compare(value, op, target)) === want;

/** The value for a field, or `null` in place of it if there is none. */
function choose(field: string, literals: Literal[]): { value: Json | undefined } | null {
  const good = candidates(field, literals).findIndex((v) => literals.every((l) => fulfils(v, l)));
  return good < 0 ? null : { value: candidates(field, literals)[good] };
}

/* --- an event for a condition --- */

const MAX_WAYS = 64;

/** The ways to make a condition true (or false): in each, everything has to hold. */
function ways(p: Predicate, want: boolean): { cmp: Cmp; want: boolean }[][] {
  if (p.kind === "cmp") return [[{ cmp: p, want }]];
  if (p.kind === "not") return ways(p.item, !want);
  const parts = p.items.map((item) => ways(item, want));
  if ((p.kind === "or") === want) return parts.flat().slice(0, MAX_WAYS);
  return parts.reduce((all, part) => all.flatMap((a) => part.map((b) => [...a, ...b])).slice(0, MAX_WAYS), [[]]);
}

const allOf = (...items: (Predicate | null | undefined)[]): Predicate => ({
  kind: "and",
  items: items.filter((p) => p !== null && p !== undefined),
});
const not = (item: Predicate | null | undefined): Predicate => ({ kind: "not", item: item ?? allOf() });

/** "alias.field" of an event that is there already */
function bound(name: string, bindings: Bindings): { value: Json | undefined } | null {
  const dot = name.indexOf(".");
  const event = dot < 0 ? undefined : bindings[name.slice(0, dot)];
  return event ? { value: event[name.slice(dot + 1)] } : null;
}

/** An event with the fields of `fixed` for which the condition holds. */
function solve(where: Predicate, fixed: Event, bindings: Bindings): Event | null {
  for (const way of ways(where, true)) {
    const byField = new Map<string, Literal[]>();
    let possible = true;
    for (const { cmp, want } of way) {
      const { field, op, value = null } = cmp;
      const target = isRef(value) ? (bound(value.ref, bindings)?.value ?? undefined) : value;
      const literal: Literal = { field, op, target: op === "exists" ? null : target, want };
      const earlier = bound(field, bindings);
      if (earlier) possible &&= fulfils(earlier.value, literal);
      else byField.set(field, [...(byField.get(field) ?? []), literal]);
    }
    const event = { ...fixed };
    for (const [field, literals] of byField) {
      if (!possible) break;
      const chosen = Object.hasOwn(fixed, field)
        ? literals.every((l) => fulfils(fixed[field], l)) && { value: fixed[field] }
        : choose(field, literals);
      if (!chosen) possible = false;
      else if (chosen.value !== undefined) event[field] = chosen.value;
    }
    if (possible) return event;
  }
  return null;
}

/* --- the events for a pattern --- */

const MAX_EVENTS = 2000;
const USUAL_GAP_MS = 1000;

interface Timed {
  at: number;
  stream: string;
  event: Event;
}

/** Collects the events of an example. */
class Script {
  readonly events: Timed[] = [];
  sure = true;
  now = 0;
  /** Fields that later steps ask an event for, by its alias */
  private readonly asked = new Map<string, Map<string, boolean>>();

  constructor(
    rule: Rule,
    /** The fields of `partition_by`: the same in all events */
    readonly fixed: Event,
  ) {
    const note = (name: string, numeric: boolean) => {
      const dot = name.indexOf(".");
      if (dot < 0) return;
      const alias = name.slice(0, dot);
      const field = name.slice(dot + 1);
      const fields = this.asked.get(alias) ?? new Map<string, boolean>();
      fields.set(field, numeric || (fields.get(field) ?? NUMERIC_NAME.test(field)));
      this.asked.set(alias, fields);
    };
    for (const { field, op, value } of comparisons(rule.pattern)) {
      note(field, NUMERIC_OPS.includes(op));
      if (isRef(value)) note(value.ref, NUMERIC_OPS.includes(op));
    }
  }

  /** The first of the conditions that some event fulfils; without one the example is not sure. */
  make(alias: string | null, wheres: Predicate[], bindings: Bindings, fixed: Event = {}): Event {
    const known = { ...this.fixed, ...fixed };
    let event: Event | null = null;
    for (const where of wheres) event ??= solve(where, known, bindings);
    if (event === null) {
      this.sure = false;
      event = known;
    }
    for (const [field, numeric] of this.asked.get(alias ?? "") ?? []) event[field] ??= sample(field, 1, numeric);
    return event;
  }

  add(stream: string | undefined, event: Event, gap: number): void {
    if (this.events.length >= MAX_EVENTS) {
      this.sure = false;
      return;
    }
    if (this.events.length > 0) this.now += gap;
    this.events.push({ at: this.now, stream: stream ?? "default", event });
  }
}

/** The comparisons of the parts that have to happen. */
function comparisons(node: PatternNode): Cmp[] {
  const inside = (p: Predicate | null | undefined): Cmp[] => {
    if (!p) return [];
    if (p.kind === "cmp") return [p];
    return p.kind === "not" ? inside(p.item) : p.items.flatMap(inside);
  };
  if (node.kind === "all_of" || node.kind === "any_of") return node.items.flatMap(comparisons);
  if (node.kind === "sequence") {
    return node.steps.flatMap((s) => (s.mode === "not" ? [] : inside(s.event.where)));
  }
  return inside(node.where);
}

const gapFor = (count: number, limit: number) => Math.min(USUAL_GAP_MS, Math.floor(limit / (count + 1)));
const limitOf = (ms: Num | null | undefined, outer: number) =>
  ms === null || ms === undefined ? outer : Math.min(outer, Number(String(ms)));

function playSequence(script: Script, node: SequenceNode, limit: number): void {
  const bindings: Bindings = {};
  const steps = node.steps.map((step, i) => {
    const { min = 1, max = 1 } = step.quantifier ?? {};
    return { step, alias: step.event.alias ?? `step_${i}`, min: Number(String(min)), max: max === null ? Infinity : Number(String(max)) };
  });
  const taken = steps.filter(({ step }) => step.mode !== "not");
  // half of the time, so that more repetitions than the fewest fit too
  const gap = gapFor(2 * taken.reduce((n, s) => n + Math.min(s.min, MAX_EVENTS), 0), limitOf(node.within_ms, limit));
  /** Steps that could still take the next event */
  let open: { step: Step; left: number; alias: string }[] = [];

  const play = (step: Step, alias: string, wheres: Predicate[]) => {
    const event = script.make(alias, wheres, bindings);
    bindings[alias] = event;
    script.add(step.event.stream, event, gap);
  };

  for (const { step, alias, min, max } of taken) {
    const { where } = step.event;
    const until = step.quantifier?.until;
    for (let n = 0; n < Math.min(min, MAX_EVENTS + 1); n++) {
      if (n > 0) {
        play(step, alias, until ? [allOf(where, not(until)), allOf(where)] : [allOf(where)]);
        continue;
      }
      // An open step takes what it can, so an event it does not want is best.
      const rivals = open.filter(({ step: o }) => o.event.stream === step.event.stream && (o.quantifier?.greedy ?? true));
      const apart = allOf(where, ...rivals.map(({ step: o }) => not(o.event.where)));
      const last = rivals.at(-1);
      if (last && solve(apart, script.fixed, bindings) === null) {
        const end = last.step.quantifier?.until;
        if (end) {
          const both = allOf(where, end);
          if (solve(both, script.fixed, bindings)) {
            play(step, alias, [both]);
            continue;
          }
          script.add(last.step.event.stream, script.make(null, [end], bindings), gap);
        } else if (last.left < 50) {
          for (let k = 0; k < last.left; k++) play(last.step, last.alias, [allOf(last.step.event.where)]);
        } else script.sure = false;
        play(step, alias, [allOf(where)]);
      } else play(step, alias, [apart]);
    }
    if (min > 0) open = [];
    if (max > min) open.push({ step, left: max - min, alias });
  }
}

const COUNTING: readonly string[] = ["count", "distinct_count"];

/** The values of the field for which the measure is what the rule looks for. */
function windowValues({ agg, op, value }: WindowNode): (number | null)[][] {
  const literal: Literal = { field: "", op, target: value, want: true };
  const good = (n: number) => fulfils(n, literal);
  if (![...NUMERIC_OPS, "==", "!="].includes(op) || agg === "rate") return [];
  if (COUNTING.includes(agg)) {
    for (let n = 1; n <= MAX_EVENTS; n++) {
      if (good(n)) return [Array.from({ length: n }, (_, i) => (agg === "count" ? null : i + 1))];
    }
    return [];
  }
  const targets = (candidates("value", [literal]) as unknown[]).filter((v): v is number => typeof v === "number" && good(v));
  const round = (n: number) => Number(n.toPrecision(12));
  return targets.map((n) => {
    switch (agg) {
      case "sum": {
        const half = Number.isInteger(n) ? Math.floor(n / 2) : round(n / 2);
        return [half, round(n - half)];
      }
      case "delta":
        return [10, round(10 + n)];
      case "stddev":
        return [10, round(10 + n * Math.SQRT2)];
      case "variance":
        return n < 0 ? [] : [10, round(10 + Math.sqrt(2 * n))];
      default:
        return [n, n, n];
    }
  });
}

/** Events of a window that arrive at the speed that the rule looks for. */
function rateGap({ op, value }: WindowNode, limit: number): { count: number; gap: number } | null {
  const literal: Literal = { field: "", op, target: value, want: true };
  for (const count of [3, 2, 5, 10, 50, 200]) {
    for (const gap of [1000, 500, 200, 100, 50, 20, 10, 5, 2, 1, 5000, 10_000, 30_000, 60_000]) {
      const span = (count - 1) * gap;
      if (span < limit && fulfils((count * 1000) / span, literal)) return { count, gap };
    }
  }
  return null;
}

function playWindow(script: Script, node: WindowNode, outer: number): void {
  const { type, size_ms, gap_ms } = node.window;
  const size = limitOf(type === "session" ? gap_ms : size_ms, Infinity);
  const field = node.field;
  const rate = node.agg === "rate" ? rateGap(node, Math.min(outer, type === "session" ? Infinity : size)) : null;
  const choices = rate ? [Array<number | null>(rate.count).fill(null)] : windowValues(node);
  const fits = (values: (number | null)[]) =>
    values.length > 0 &&
    values.every((v) => {
      const event = solve(allOf(node.where), v === null ? script.fixed : { ...script.fixed, [field]: v }, {});
      return event !== null && (event[field] === undefined || Number.isFinite(toNumber(event[field])));
    });
  let values = choices.find(fits);
  if (!values || Object.hasOwn(script.fixed, field)) {
    script.sure = false;
    values ??= [null];
  }
  const span = type === "session" ? Infinity : size;
  const gap = rate?.gap ?? Math.min(gapFor(values.length, Math.min(span, outer)), size);
  for (const v of values) {
    const event = script.make(null, [allOf(node.where)], {}, v === null ? {} : { [field]: v });
    if (field !== "") event[field] ??= sample(field, 1, true);
    script.add(node.stream, event, gap);
  }
}

function play(script: Script, node: PatternNode, limit: number): void {
  switch (node.kind) {
    case "event":
      return script.add(node.stream, script.make(node.alias ?? null, [allOf(node.where)], {}), gapFor(1, limit));
    case "sequence":
      return playSequence(script, node, limit);
    case "window":
      return playWindow(script, node, limit);
    case "all_of": {
      const each = limitOf(node.within_ms, limit) / (node.items.length + 1);
      for (const item of node.items) play(script, item, each);
    }
  }
}

/** The first part of `any_of` that surely matches stands for all. */
function plain(node: PatternNode, isSure: (n: PatternNode) => boolean): PatternNode {
  if (node.kind === "all_of") return { ...node, items: node.items.map((n) => plain(n, isSure)) };
  if (node.kind !== "any_of") return node;
  const items = node.items.map((n) => plain(n, isSure));
  return items.find(isSure) ?? items[0] ?? { kind: "event" };
}

const windowSizes = (node: PatternNode): number[] =>
  eventsAndWindows(node).flatMap((n) =>
    n.kind === "window" && n.window.type === "tumbling" ? [limitOf(n.window.size_ms, Infinity)] : [],
  );

/** The value that all events have in a field of `partition_by`. */
function partitionValue(field: string, found: Cmp[]): Json {
  const literals = found.flatMap(({ field: f, op, value = null }): Literal[] =>
    f === field && !isRef(value) ? [{ field, op, target: value, want: true }] : [],
  );
  const equal = literals.filter((l) => l.op === "==");
  return choose(field, literals)?.value ?? equal[0]?.target ?? sample(field);
}

/** Events that make the rule raise an alert, if it finds some, with times up to `now`. */
export function exampleEvents(rule: Rule, now: number): Example {
  const found = comparisons(rule.pattern);
  const fixed = Object.fromEntries((rule.partition_by ?? []).map((f) => [f, partitionValue(f, found)]));
  const run = (node: PatternNode) => {
    const script = new Script(rule, fixed);
    play(script, node, Infinity);
    return script;
  };
  const node = plain(rule.pattern, (n) => run(n).sure);
  const { events, sure } = run(node);

  if (node.kind === "event" && node.where) {
    // first one that the rule lets pass, to see the difference
    const usual = solve(not(node.where), fixed, {});
    if (usual) {
      for (const e of events) e.at += USUAL_GAP_MS;
      events.unshift({ at: 0, stream: node.stream ?? "default", event: usual });
    }
  }
  const last = events.at(-1)?.at ?? 0;
  const size = Math.max(1, ...windowSizes(node).filter(Number.isFinite));
  const unit = Math.max(size, USUAL_GAP_MS);
  const start = Math.floor((now - last - (size > 1 ? size : 0)) / unit) * unit;
  const begin = start - (start % size); // the whole of a window of fixed times
  return {
    sure,
    events: events.map(({ at, stream, event }) => ({ stream, event: { timestamp: begin + at, ...event } })),
  };
}

/* --- the text of the user --- */

export interface ReadEvents {
  events: unknown[];
  /** `line` is `null` for a list, which is read as a whole. */
  errors: { line: number | null; cause: unknown }[];
}

/** A list of events, one event per line, or a single one over several lines. */
export function readEvents(text: string): ReadEvents {
  const whole = text.trim();
  if (whole === "") return { events: [], errors: [] };
  const isList = whole.startsWith("[");
  if (isList || whole.startsWith("{")) {
    try {
      const value = parseJson(whole);
      return { events: Array.isArray(value) ? value : [value], errors: [] };
    } catch (cause) {
      if (isList) return { events: [], errors: [{ line: null, cause }] };
    }
  }
  const out: ReadEvents = { events: [], errors: [] };
  text.split(/\r\n|\n|\r/).forEach((line, i) => {
    if (line.trim() === "") return;
    try {
      out.events.push(parseJson(line));
    } catch (cause) {
      out.errors.push({ line: i + 1, cause });
    }
  });
  return out;
}

/** One event per line, which is easy to read and to change. */
export const writeEvents = (events: unknown[]): string => events.map((e) => toJson(e)).join("\n");

/** An event of a rule that reads several streams, as the user writes it: with its stream. */
export const wrap = ({ stream, event }: { stream: string; event: unknown }): unknown => ({ stream, event });

/** Takes events apart that are written as `wrap` does. `wrong` has the positions of the others. */
export function splitStreams(items: unknown[]): { events: unknown[]; streams: string[]; wrong: number[] } {
  const out: ReturnType<typeof splitStreams> = { events: [], streams: [], wrong: [] };
  items.forEach((item, i) => {
    const { stream, event, ...rest } = isObject(item) ? item : {};
    const named = typeof stream === "string" && stream.length > 0 && stream.length <= 64;
    if (!named || event === undefined || Object.keys(rest).length > 0) {
      out.wrong.push(i);
      return;
    }
    out.streams.push(stream);
    out.events.push(event);
  });
  return out;
}

/** The time of the last event as the server reads it, to say how much time passes after it. */
export function lastTime(events: unknown[]): number {
  return events.reduce<number>((last, event, i) => {
    const own = isObject(event) && isNumeric(event.timestamp) ? Math.trunc(Number(String(event.timestamp))) : i;
    return Math.max(last, own);
  }, 0);
}

export interface Batch {
  stream: string;
  /** The position of its first event */
  start: number;
  events: unknown[];
}

/** Splits events so that each request has those of one stream, and no more events or bytes than the
 * server takes. `streams` has the stream of each event, and `tooLarge` the positions of the events that
 * are too large for a request of their own: they are in no batch. */
export function splitBatches(
  streams: string[],
  events: unknown[],
  limits: { events: number; bytes: number },
): { batches: Batch[]; tooLarge: number[] } {
  const bytesOf = (value: unknown) => new TextEncoder().encode(toJson(value)).length;
  const batches: Batch[] = [];
  const tooLarge: number[] = [];
  let size = 0;
  events.forEach((event, i) => {
    const stream = streams[i]!;
    const empty = bytesOf({ stream, events: [] });
    const bytes = bytesOf(event) + 1; // and a comma
    if (empty + bytes - 1 > limits.bytes) {
      tooLarge.push(i);
      return;
    }
    const batch = batches.at(-1);
    // the events of a batch follow each other, as the server counts them from its first one
    const next = batch?.stream === stream && batch.start + batch.events.length === i;
    if (next && batch.events.length < limits.events && size + bytes <= limits.bytes) {
      batch.events.push(event);
      size += bytes;
    } else {
      batches.push({ stream, start: i, events: [event] });
      size = empty + bytes - 1; // no comma after the first one
    }
  });
  return { batches, tooLarge };
}
