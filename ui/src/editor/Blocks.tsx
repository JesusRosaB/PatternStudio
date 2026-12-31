import { useT } from "../i18n";
import { useEditing } from "./context";
import { Details, type Missing, Options } from "./blocks/Details";
import { PatternBlock } from "./blocks/Pattern";

export function Blocks({ missing }: { missing: Missing }) {
  const t = useT();
  const { rule } = useEditing();
  return (
    <div className="stack">
      <Details missing={missing} />
      <section className="pattern-area" aria-label={t("pattern.title")}>
        <h2>{t("pattern.title")}</h2>
        <PatternBlock node={rule.pattern} path={["pattern"]} />
      </section>
      <Options />
    </div>
  );
}
