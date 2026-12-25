/**
 * The rule in the editor. It is kept for the tab (`sessionStorage`), so it survives a reload, a new
 * token and a visit to the Test page, which reads it with `loadDraft`.
 */
import { isNumeric, parseJson, toJson } from "../api/json";
import { newRule } from "../rule/edit";
import { isObject, isRule, readRule, type Rule } from "../rule/model";
import { createStore, readStorage, useStore, writeStorage } from "./store";

const KEY = "ps.draft";

/** The stored rule that the draft changes. */
export interface Base {
  readonly id: string;
  /** The rule as the server has it, as compact JSON */
  readonly text: string;
  readonly version: number;
  readonly updated: number;
}

export interface Draft {
  /** `null`: the rule is new. */
  readonly base: Base | null;
  /** `null`: nothing yet, or a stored rule that only the JSON view can show (see `text`). */
  readonly rule: Rule | null;
  /** JSON the user wrote that is not in `rule`, because it has an error. */
  readonly text: string | null;
  /** What the user has in the sentence box and has not sent; not kept with the draft. */
  readonly sentence: string;
  /** Changes when another rule takes the place of this one; not kept with the draft. */
  readonly session: number;
  /**
   * The rule that this is, also before it has an id: another number, another rule. A late answer
   * about one says nothing about the other. Not kept with the draft.
   */
  readonly work: number;
}

/** A rule as the API returns it. */
export interface StoredRule {
  rule: unknown;
  version: number;
  updated_at_ms: number;
}

const EMPTY: Draft = { base: null, rule: null, text: null, sentence: "", session: 0, work: 0 };

let works = 0;
export const newWork = () => ++works;

function readBase(value: unknown): Base | null {
  if (!isObject(value)) return null;
  const { id, text, version, updated } = value;
  if (typeof id !== "string" || typeof text !== "string") return null;
  parseJson(text); // throws if it is damaged
  return isNumeric(version) && isNumeric(updated)
    ? { id, text, version: Number(version), updated: Number(updated) }
    : null;
}

function initial(): Draft {
  const stored = readStorage("sessionStorage", KEY);
  if (stored === null) return EMPTY;
  try {
    const value = parseJson(stored);
    if (!isObject(value)) return EMPTY;
    const base = readBase(value.base);
    if (base === null && value.base !== null) return EMPTY;
    const rule = readRule(value.rule);
    // more levels than the server and `readRule` take: the text is still worth keeping
    const deep = rule === null && isRule(value.rule) ? toJson(value.rule, 2) : null;
    const text = typeof value.text === "string" ? value.text : deep;
    if (rule === null && text === null) return EMPTY;
    if (base && rule && rule.id !== base.id) return EMPTY;
    return { ...EMPTY, base, rule, text };
  } catch {
    return EMPTY;
  }
}

const store = createStore<Draft>(initial());

function set(next: Draft): void {
  store.set(next);
  const { base, rule, text } = next;
  const empty = rule === null && text === null;
  writeStorage("sessionStorage", KEY, empty ? null : toJson({ base, rule, text }));
}

const nextSession = () => store.get().session + 1;

/** What the editor shows of a stored rule: only JSON if the blocks cannot show it. */
export function contentOf(stored: unknown): Pick<Draft, "rule" | "text"> {
  const rule = readRule(stored);
  return { rule, text: rule ? null : toJson(stored, 2) };
}

export const draft = {
  get: store.get,
  /** Changes the rule, or the text that is not a rule yet. */
  change: (change: Partial<Pick<Draft, "rule" | "text" | "work" | "sentence">>) => set({ ...store.get(), ...change }),
  /** Starts with a stored rule. */
  open(id: string, stored: StoredRule): void {
    set({ ...EMPTY, base: baseOf(id, stored), ...contentOf(stored.rule), session: nextSession(), work: newWork() });
  },
  /**
   * The server stored `sent`, which was the draft with the number `work`. Changes made since then
   * stay. False if another rule, or a later version of this one, has taken its place.
   */
  saved(work: number, sent: Rule, id: string, stored: StoredRule): boolean {
    const now = store.get();
    if (now.work !== work || now.rule === null) return false;
    if (now.base && (now.base.id !== id || now.base.version > stored.version)) return false;
    const rule = now.rule === sent ? (readRule(stored.rule) ?? sent) : { ...now.rule, id };
    set({ ...now, base: baseOf(id, stored), rule });
    return true;
  },
  /** Makes a new rule of the draft: the stored one is gone. */
  detach: () => set({ ...store.get(), base: null, work: newWork() }),
  clear: () => set({ ...EMPTY, session: nextSession(), work: newWork() }),
  /** For tests: start as a new tab does. */
  reset: () => store.set(initial()),
};

function baseOf(id: string, { rule, version, updated_at_ms }: StoredRule): Base {
  return { id, text: toJson(rule), version, updated: updated_at_ms };
}

const BLANK = toJson(newRule());

/** Whether there is nothing in the draft that a user or the assistant made. */
export function isBlank({ base, rule, text }: Draft): boolean {
  return base === null && text === null && (rule === null || toJson(rule) === BLANK);
}

/** Whether closing the draft would lose something. */
export function isDirty(now: Draft): boolean {
  const { base, rule, text } = now;
  if (base === null) return !isBlank(now);
  if (text !== null) return rule !== null || text !== toJson(parseJson(base.text), 2);
  return toJson(rule) !== base.text;
}

export const useDraft = (): Draft => useStore(store);

/** The rule in the editor, or `null` if there is none. It can be one that the server refuses. */
export const loadDraft = (): Rule | null => store.get().rule;

window.addEventListener("beforeunload", (e) => {
  if (isDirty(store.get())) e.preventDefault();
});
