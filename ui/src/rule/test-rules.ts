/** The rules of `scripts/export_ui_fixtures.py`, for tests only. */
import { parseJson } from "../api/json";
import text from "./fixtures/rules.json?raw";
import type { Path, Rule } from "./model";

export const rulesText = text;

/** A new copy, frozen in full: an edit that changes its input throws. */
export function fixtures(): Record<string, Rule> {
  return freeze(parseJson(text)) as Record<string, Rule>;
}

export function fixture(id: string): Rule {
  const rule = fixtures()[id];
  if (!rule) throw new Error(`no fixture ${id}`);
  return rule;
}

export function freeze<T>(value: T): T {
  if (typeof value === "object" && value !== null) {
    Object.values(value).forEach(freeze);
    Object.freeze(value);
  }
  return value;
}

/** Every place of a document with its value, the document itself first. */
export function places(value: unknown, path: Path = []): [Path, unknown][] {
  const inside =
    typeof value === "object" && value !== null && !("isLosslessNumber" in value)
      ? Object.entries(value).flatMap(([key, item]) =>
          places(item, [...path, Array.isArray(value) ? Number(key) : key]),
        )
      : [];
  return [[path, value], ...inside];
}
