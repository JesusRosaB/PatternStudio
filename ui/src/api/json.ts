/**
 * JSON without loss. A number becomes a JavaScript `number` only when that number is written with
 * the same digits again. Every other one stays a `LosslessNumber`: integers outside the safe range,
 * and also `30.0` or `1e5`, because the server takes a rule with `30` for a changed one.
 *
 * So a value from the server can be a `LosslessNumber` (an object): test with `isNumeric`, show with
 * `String(value)` and calculate with `Number(value)`.
 */
import { LosslessNumber, isLosslessNumber, parse, stringify } from "lossless-json";

export { LosslessNumber };

function parseNumber(text: string): number | LosslessNumber {
  const n = Number(text);
  const exact = String(n) === text && (!Number.isInteger(n) || Number.isSafeInteger(n));
  return exact ? n : new LosslessNumber(text);
}

/** Throws a `SyntaxError`, also for an object with one key twice and different values. */
export function parseJson(text: string): unknown {
  return parse(text, undefined, { parseNumber });
}

export function toJson(value: unknown, indent?: number): string {
  return stringify(value, undefined, indent) ?? "null";
}

export function isNumeric(value: unknown): value is number | LosslessNumber {
  return typeof value === "number" || isLosslessNumber(value);
}
