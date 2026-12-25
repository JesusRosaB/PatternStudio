/** The problems of a rule in words, and the block each one is about. */
import type { MessageKey, Params, T } from "../i18n";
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

// The messages of `ir/validate.py` that a beginner is likely to see. Others are shown as they are.
const KNOWN: [RegExp, MessageKey][] = [
  [/^id must /, "problem.id"],
  [/^'between' in .* needs a list of two numbers$/, "problem.between"],
  [/^'between' in .* needs the low bound first$/, "problem.betweenOrder"],
  [/^'(?:and|or)' in .* needs at least one condition$/, "problem.emptyGroup"],
  [/^sequence must have at least one step$/, "problem.emptySequence"],
  [/^composite pattern must have at least one item$/, "problem.emptyGroup"],
  [/^a sequence must start with a 'match' step/, "problem.firstNot"],
  [/^a trailing 'not' step requires within_ms$/, "problem.lastNot"],
  [/^reference to unknown or later alias: '(.*)'$/, "problem.alias"],
  [/^duplicate alias: '(.*)'$/, "problem.duplicateAlias"],
  [/^alias '(.*)' is reserved/, "problem.reservedAlias"],
  [/^reference '(.*)' in .* Refs are only allowed inside a sequence/, "problem.refOutside"],
  [/^quantifier (?:min must be <= max|min must be >= 0|max must be >= 1)/, "problem.quantifier"],
  [/ window requires positive (?:size|gap)_ms$/, "problem.windowSize"],
  [/^(?:all_of )?within_ms must be positive$/, "problem.within"],
];

function words(t: T, message: string): string {
  for (const [pattern, key] of KNOWN) {
    const found = pattern.exec(message);
    if (found) return t(key, { name: found[1] ?? "" } satisfies Params);
  }
  return message;
}

export function toProblems(t: T, rule: Rule | null, errors: Record<string, string>[]): Problem[] {
  return errors.map(({ path = "$", message = "" }) => ({
    message: path === "id" && rule?.id === "" ? t("details.id.missing") : words(t, message),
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
