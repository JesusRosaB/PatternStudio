/**
 * A text that a regular expression finds, for example events. It knows the usual parts (classes,
 * groups, choices, repetitions) and ignores the rest, so the caller has to check the result.
 */
const CLASSES: Record<string, string> = { d: "1", w: "a", s: " ", D: "a", W: "-", S: "a", t: "\t", n: "\n", r: "\r" };
const MAX = 200;

export function regexSample(pattern: string): string {
  let at = 0;

  function choice(): string {
    const first = sequence();
    while (pattern[at] === "|") {
      at++;
      sequence();
    }
    return first;
  }

  function sequence(): string {
    let out = "";
    while (at < pattern.length && pattern[at] !== "|" && pattern[at] !== ")") {
      const part = atom();
      out += part.repeat(times());
    }
    return out.slice(0, MAX);
  }

  /** The fewest repetitions; one of `*`, as an empty text explains little. */
  function times(): number {
    const found = /^(?:[*+?]|\{(\d+)(?:,\d*)?\})[?+]?/.exec(pattern.slice(at));
    if (!found) return 1;
    at += found[0].length;
    return found[1] === undefined ? 1 : Math.min(MAX, Number(found[1]));
  }

  function atom(): string {
    const c = pattern[at++]!;
    if (c === "(") {
      const special = /^\?(?:P?<[A-Za-z_]\w*>|[a-zA-Z]*:|(<?[=!])|[a-zA-Z]+(?=\)))/.exec(pattern.slice(at));
      if (special) at += special[0].length;
      const inner = choice();
      at++; // the ")"
      return special?.[1] ? "" : inner; // what a look-around sees is not part of the text
    }
    if (c === "[") return charClass();
    if (c === "\\") return escape();
    if (c === "^" || c === "$") return "";
    return c === "." ? "a" : c;
  }

  function escape(): string {
    const c = pattern[at++] ?? "";
    if (c === "b" || c === "B" || c === "A" || c === "Z") return "";
    return CLASSES[c] ?? c;
  }

  function charClass(): string {
    const start = at;
    const negated = pattern[at] === "^";
    if (negated) at++;
    let first = "";
    do {
      const c = pattern[at++] ?? "]";
      const text = c === "\\" ? escape() : c;
      first ||= text;
    } while (at < pattern.length && pattern[at] !== "]");
    at++;
    if (!negated) return first;
    try {
      const whole = new RegExp(`[${pattern.slice(start, at)}`);
      return [..."abz019_- ."].find((c) => whole.test(c)) ?? "";
    } catch {
      return "";
    }
  }

  return choice();
}
