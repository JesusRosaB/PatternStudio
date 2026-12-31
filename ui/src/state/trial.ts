/** What the user wrote in the Test page, for as long as the console is open. It is not stored: the
 * events may be real data. */
import type { Rule } from "../rule/model";
import { createStore, useStore } from "./store";

export interface Trial {
  text: string;
  /** The id of a stored rule. `null`: the rule in the editor, if there is one. */
  ruleId: string | null;
  /** The last example, the rule it is for, and what the user had before it. */
  example: { text: string; rule: Rule; sure: boolean; before: string } | null;
}

const EMPTY: Trial = { text: "", ruleId: null, example: null };
const store = createStore<Trial>(EMPTY);

export const trial = {
  get: store.get,
  change: (change: Partial<Trial>) => store.set({ ...store.get(), ...change }),
  reset: () => store.set(EMPTY),
};

export const useTrial = (): Trial => useStore(store);
