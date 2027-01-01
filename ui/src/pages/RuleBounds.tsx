import type { Schema } from "../api/client";
import { useLoad } from "../api/useLoad";
import { formatNumber, formatTime, useLang, useT } from "../i18n";
import type { PatternNode, Rule } from "../rule/model";
import { Notice } from "../ui";
import { pathOf } from "./rule-paths";

/** What the server gives a repeating step without `max` that does not state its bound (R26). */
export const DEFAULT_RUN_BOUND = 1000;

/** The bound of every repeating step without `max`, in the order of the rule, with its step number. */
export function runBounds(rule: Rule | null): { step: number; bound: number }[] {
  const out: { step: number; bound: number }[] = [];
  const visit = (node: PatternNode) => {
    if (node.kind === "sequence") {
      node.steps.forEach((step, i) => {
        const q = step.quantifier;
        if ((step.mode ?? "match") === "match" && q && q.max === null) {
          out.push({ step: i + 1, bound: Number(q.max_run_events ?? DEFAULT_RUN_BOUND) });
        }
      });
    } else if (node.kind === "all_of" || node.kind === "any_of") {
      node.items.forEach(visit);
    }
  };
  if (rule) visit(rule.pattern);
  return out;
}

/**
 * The page of a stored rule: how many events its repeating steps keep, and how often an open
 * sequence went over that bound and was dropped (an overflow).
 */
export function RuleBounds({ id, rule }: { id: string; rule: Rule | null }) {
  const t = useT();
  const lang = useLang();
  const bounds = runBounds(rule);
  const { data } = useLoad<Schema<"RuleOut">>(bounds.length ? pathOf(id) : null);
  if (!bounds.length) return null;
  const overflow = data?.overflow;
  return (
    <Notice tone={overflow && overflow.count > 0 ? "warning" : "info"}>
      <p>
        {bounds
          .map(({ step, bound }) => t("bounds.step", { step, bound: formatNumber(lang, bound) }))
          .join(" ")}
      </p>
      {overflow && (
        <p>
          {overflow.count > 0
            ? t("bounds.overflows", {
                count: formatNumber(lang, overflow.count),
                time: formatTime(lang, overflow.last_ms),
              })
            : t("bounds.none")}
        </p>
      )}
    </Notice>
  );
}
