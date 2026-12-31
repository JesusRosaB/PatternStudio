/** What is wrong with a text that is not JSON, in words. */
import type { MessageKey, T } from ".";

// the messages of lossless-json, which are in English
const KNOWN: [RegExp, MessageKey][] = [
  [/^Comma ',' expected/, "syntax.comma"],
  [/^Colon ':' expected/, "syntax.colon"],
  [/^JSON value expected/, "syntax.value"],
  [/^Array item expected/, "syntax.item"],
  [/^Expected end of input/, "syntax.after"],
  [/^Invalid number/, "syntax.number"],
  [/^End of string/, "syntax.string"],
  [/^Quoted object key expected/, "syntax.key"],
  [/^Duplicate key '(.*)' encountered/s, "syntax.duplicate"],
  [/^Quoted object key or end of object/, "syntax.object"],
  [/^Array item or end of array/, "syntax.array"],
  [/^Invalid character/, "syntax.character"],
  [/^Invalid escape character/, "syntax.escape"],
  [/^Object value expected/, "syntax.fieldValue"],
  [/^Invalid unicode character/, "syntax.unicode"],
];

export function syntaxText(t: T, error: unknown): string {
  if (error instanceof RangeError) return t("json.tooDeep");
  const { message } = error as Error;
  for (const [pattern, key] of KNOWN) {
    const found = pattern.exec(message);
    if (!found) continue;
    const what = t(key, { name: found[1] ?? "" });
    const n = Number(/ at position (\d+)$/.exec(message)?.[1] ?? 0) + 1;
    return t(message.includes("but reached end of input") ? "syntax.atEnd" : "syntax.at", { what, n });
  }
  return message;
}
