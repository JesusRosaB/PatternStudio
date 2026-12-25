/** The problems of a rule in words, and the block each one is about. */
import type { T } from "../i18n";
import { en } from "../i18n/en";
import { isObject, type Path, type Rule } from "../rule/model";

export interface Problem {
  message: string;
  /** The place as the server gives it; "" for the whole rule */
  place: string;
  /** The nearest block of the editor, if there is one */
  block: Path | null;
}

/** The part of the rule that a path of the server leads to, as far as it exists. The server puts
 * the kind of a node into the path (`pattern.sequence.steps.0`), or writes `pattern.steps[0]`. */
export function resolvePlace(rule: Rule, place: string): Path {
  const path: Path = [];
  let value: unknown = rule;
  let kindSeen = false;
  for (const part of place.replace(/\[(\d+)\]/g, ".$1").split(".")) {
    if (Array.isArray(value)) {
      if (!/^\d+$/.test(part) || Number(part) >= value.length) break;
      path.push(Number(part));
      value = value[Number(part)];
    } else if (isObject(value)) {
      if (!kindSeen && value.kind === part) {
        kindSeen = true;
        continue;
      }
      if (!Object.hasOwn(value, part)) break;
      path.push(part);
      value = value[part];
    } else break;
    kindSeen = false;
  }
  return path;
}

/** The innermost block that holds `path`: a pattern, a step or a condition. */
export function blockOf(rule: Rule, path: Path): Path | null {
  let value: unknown = rule;
  let block: Path | null = null;
  path.forEach((key, i) => {
    value = (value as Record<string | number, unknown> | undefined)?.[key];
    const isStep = path[i - 1] === "steps";
    if (key === "value") return; // data, whatever it looks like
    if (isStep || (isObject(value) && "kind" in value && key !== "event")) {
      block = path.slice(0, i + 1);
    }
  });
  return block;
}

// The English messages of `ir/validate.py` that a beginner is likely to see, in plainer words. The
// Spanish of the server (`api/messages_es.py`) is plain already, and no pattern fits it.
const PLAIN: [RegExp, string][] = [
  [/^id must match /, en["problem.id"]],
  [/^'between' in .* needs a list of two numbers$/, "“Is between” needs two numbers."],
  [/^'between' in .* needs the low bound first$/, "In “is between”, the lower number goes first."],
  [/^'(?:and|or)' in .* needs at least one condition$/, "A group has nothing in it."],
  [/^sequence must have at least one step$/, "The sequence has no steps."],
  [/^composite pattern must have at least one item$/, "A group has nothing in it."],
  [/^a sequence must start with a 'match' step/, "The first step has to be something that happens."],
  [/^a trailing 'not' step requires within_ms$/, "The last step is something that must not happen, so the sequence needs a time limit."],
  [/^reference to unknown or later alias: '(.*)'$/, "“{name}” refers to a step that is not before this one."],
  [/^duplicate alias: '(.*)'$/, "Two events have the same name: {name}."],
  [/^alias '(.*)' is reserved/, "The name {name} is reserved. Choose another one."],
  [/^reference '(.*)' in .* Refs are only allowed inside a sequence/, "{name} refers to an earlier step, which only works inside a sequence."],
  [/^quantifier (?:min must be <= max|min must be >= 0|max must be >= 1)/, "The number of times is not possible: the first number must not be greater than the second, and the second is at least 1."],
  [/ window requires positive (?:size|gap)_ms$/, "The window needs a length of time."],
  [/^(?:all_of )?within_ms must be positive$/, "The time limit must be more than 0."],
];

function words(message: string): string {
  for (const [pattern, text] of PLAIN) {
    const found = pattern.exec(message);
    if (found) return text.replace("{name}", () => found[1] ?? "");
  }
  return message;
}

export function toProblems(t: T, rule: Rule | null, errors: Record<string, string>[]): Problem[] {
  return errors.map(({ path = "$", message = "" }) => ({
    message: path === "id" && rule?.id === "" ? t("details.id.missing") : words(message),
    place: path === "$" || path === "pattern" ? "" : path,
    block: rule && blockOf(rule, resolvePlace(rule, path)),
  }));
}

/** Parts that the server takes although they are not finished: with no field nothing matches. */
export function unfinished(t: T, rule: Rule): Problem[] {
  const found: Problem[] = [];
  const visit = (value: unknown, path: Path): void => {
    if (Array.isArray(value)) value.forEach((item, i) => visit(item, [...path, i]));
    else if (isObject(value)) {
      if ((value.kind === "cmp" || value.kind === "window") && value.field === "") {
        found.push({ message: t("problem.noField"), place: "", block: path });
      }
      for (const [key, item] of Object.entries(value)) {
        if (key !== "value") visit(item, [...path, key]);
      }
    }
  };
  visit(rule.pattern, ["pattern"]);
  return found;
}
