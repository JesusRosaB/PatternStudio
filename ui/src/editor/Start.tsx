import type { ApiError } from "../api/client";
import { useLoad } from "../api/useLoad";
import { en } from "../i18n/en";
import { errorText, useT, type MessageKey, type T } from "../i18n";
import { newRule } from "../rule/edit";
import { isObject, readRule, type Rule } from "../rule/model";
import { Button, Icon, Loading, Notice } from "../ui";
import { slug } from "./slug";

/** The server has its templates in one language; the console knows them by their key. */
function translated(t: T, key: string, rule: Rule): Rule {
  const text = (part: "name" | "text", otherwise: string) => {
    const message = `template.${key}.${part}`;
    return Object.hasOwn(en, message) ? t(message as MessageKey) : otherwise;
  };
  const name = text("name", rule.name);
  return { ...rule, id: slug(name) || rule.id, name, description: text("text", rule.description ?? "") };
}

function TemplateError({ error, reload }: { error: ApiError; reload(): void }) {
  const t = useT();
  return (
    <Notice tone="warning" actions={<Button onClick={reload}>{t("action.retry")}</Button>}>
      {t("start.noTemplates")} {errorText(t, error)}
    </Notice>
  );
}

/** Ways to begin other than a sentence. */
export function Start({ onRule }: { onRule(rule: Rule): void }) {
  const t = useT();
  const { data, error, loading, reload } = useLoad<unknown>("/v2/templates");
  const templates = Object.entries(isObject(data) ? data : {}).flatMap(([key, value]) => {
    const rule = readRule(value);
    return rule ? [{ key, rule: translated(t, key, rule) }] : [];
  });
  return (
    <section className="start" aria-label={t("start.title")}>
      <h2>{t("start.title")}</h2>
      {error && <TemplateError error={error} reload={reload} />}
      {loading && !data && <Loading />}
      <div className="start-grid">
        {templates.map(({ key, rule }) => (
          <button type="button" key={key} className="start-card" onClick={() => onRule(rule)}>
            <span className={`block-icon ${rule.pattern.kind}`}>
              <Icon name={rule.pattern.kind} />
            </span>
            <strong>{rule.name}</strong>
            <span className="muted small">{rule.description}</span>
          </button>
        ))}
        <button type="button" className="start-card blank" onClick={() => onRule(newRule())}>
          <span className="block-icon">
            <Icon name="blank" />
          </span>
          <strong>{t("start.blank")}</strong>
          <span className="muted small">{t("start.blank.text")}</span>
        </button>
      </div>
    </section>
  );
}
