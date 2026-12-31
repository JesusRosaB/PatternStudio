import { useId, useState } from "react";
import { parseJson, toJson } from "../api/json";
import { useT, type T } from "../i18n";
import { syntaxText } from "../i18n/syntax";
import { readRule, type Rule } from "../rule/model";
import { Button, Icon } from "../ui";

export interface Read {
  /** What the text says, or `null` if it is not JSON */
  value: unknown;
  rule: Rule | null;
  /** Why it cannot become the draft */
  error: string | null;
}

/** Reads JSON that a user wrote. A stored rule keeps its id. */
export function readText(t: T, text: string, id: string | undefined): Read {
  let value: unknown;
  try {
    value = parseJson(text);
  } catch (cause) {
    return { value: null, rule: null, error: t("json.syntax", { message: syntaxText(t, cause) }) };
  }
  const rule = readRule(value);
  if (!rule) return { value, rule: null, error: t("json.notRule") };
  if (id !== undefined && rule.id !== id) return { value, rule: null, error: t("json.id", { id }) };
  return { value, rule, error: null };
}

export function JsonView({
  readOnly = false,
  rule,
  text,
  error,
  serverRule,
  onText,
  onUseServerRule,
  onDiscard,
}: {
  /** The token cannot change rules: the text is shown only */
  readOnly?: boolean;
  rule: Rule | null;
  /** Text with an error; `null`: the text is the rule */
  text: string | null;
  error: string | null;
  /** The rule as the server reads a text that the editor cannot show */
  serverRule: Rule | null;
  /** Returns the rule it made of the text, if it could */
  onText(text: string): Rule | null;
  onUseServerRule(rule: Rule): void;
  /** Only if there is a rule to go back to */
  onDiscard: (() => void) | null;
}) {
  const t = useT();
  const id = useId();
  // the user's own spaces and line breaks stay for as long as the rule is the one written here
  const [typed, setTyped] = useState<{ text: string; rule: Rule | null } | null>(null);
  const own = typed && typed.rule === rule ? typed.text : null;
  const shown = text ?? own ?? toJson(rule, 2);
  return (
    <div className="json-view stack">
      <div className="field">
        <label htmlFor={id}>{t("json.label")}</label>
        <p className="field-hint" id={`${id}-hint`}>
          {t("json.hint")}
        </p>
        <textarea
          id={id}
          className="code"
          spellCheck={false}
          autoComplete="off"
          autoCapitalize="none"
          wrap="off"
          readOnly={readOnly}
          value={shown}
          aria-invalid={error ? true : undefined}
          aria-describedby={`${error ? `${id}-error ` : ""}${id}-hint`}
          onChange={(e) => setTyped({ text: e.target.value, rule: onText(e.target.value) })}
        />
        {error && (
          <p className="field-error" id={`${id}-error`} role="alert">
            <Icon name="warning" />
            {error}
          </p>
        )}
      </div>
      {!readOnly && text !== null && (serverRule || onDiscard) && (
        <div className="row">
          {serverRule && (
            <Button icon="check" onClick={() => onUseServerRule(serverRule)}>
              {t("json.useServer")}
            </Button>
          )}
          {onDiscard && (
            <Button variant="ghost" onClick={onDiscard}>
              {t("json.discard")}
            </Button>
          )}
        </div>
      )}
    </div>
  );
}
