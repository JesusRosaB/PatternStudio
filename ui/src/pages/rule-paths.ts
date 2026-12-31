import type { Schema } from "../api/client";
import { errorText, type T } from "../i18n";
import { isObject } from "../rule/model";
import { draft, isDirty } from "../state/draft";

export type Stored = Schema<"StoredRuleOut">;

export const pathOf = (id: string) => `/v2/rules/${encodeURIComponent(id)}`;

/** The most that one request gives; a server keeps 1000 rules if its settings do not say more. */
export const ALL_RULES = "/v2/rules?limit=1000";

/** The id and the name also of a rule that this release cannot read. */
export function identity({ rule }: Pick<Stored, "rule">): { id: string; name: string } {
  const id = typeof rule.id === "string" ? rule.id : "";
  return { id, name: typeof rule.name === "string" && rule.name.trim() !== "" ? rule.name : id };
}

/** The editor holds a copy of the rule that is old now: it loads it again, unless it has changes. */
export function forgetCopy(id: string): void {
  const now = draft.get();
  if (now.base?.id === id && !isDirty(now)) draft.clear();
}

/** The version that the server keeps after `deploy_failed`, which says that it is stored. */
export const isSavedAnyway = (error: { code: string; details: unknown }): boolean =>
  error.code === "deploy_failed" && isObject(error.details) && error.details.deleted !== true;

export const ruleError = (t: T, error: { code: string; message: string }) => errorText(t, error, "rules");
