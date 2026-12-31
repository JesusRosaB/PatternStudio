import { createContext, useContext } from "react";
import type { MessageKey } from "../i18n";
import type { Path, Rule } from "../rule/model";

/** What can be undone, for the text of the button. */
export type Undoable = "generated" | "restarted" | "template" | "removed" | "converted" | "undone";
export const undoText = (what: Undoable): MessageKey => `undo.${what}`;

/** Where the focus goes after an edit: a block, or a button in it. */
export interface Focus {
  path: Path;
  control?: "up" | "down";
}

export interface Editing {
  rule: Rule;
  /** The rule is stored: its id stays. */
  stored: boolean;
  /** The blocks with a problem, as `path.join(".")` */
  problems: ReadonlySet<string>;
  edit(rule: Rule, focus?: Focus): void;
  /** An edit that loses something: it can be undone. */
  replace(rule: Rule, what: Undoable, focus?: Focus): void;
  /**
   * A choice in a list that can lose something. `make` gets the rule from before the first of the
   * choices made in a row in the same `list`, because the arrow keys choose every option on the way.
   * It returns that same rule for the option it had.
   */
  choose(list: string, make: (from: Rule) => Rule): void;
  openJson(): void;
}

export const EditingContext = createContext<Editing | null>(null);

export function useEditing(): Editing {
  const editing = useContext(EditingContext);
  if (!editing) throw new Error("no editor around this block");
  return editing;
}
