import { useEffect, useId, useRef, useState, type FormEvent, type KeyboardEvent, type ReactNode } from "react";
import { api, ApiError, type Schema } from "../api/client";
import { errorText, useLang, useT, type MessageKey } from "../i18n";
import { readRule, type Rule } from "../rule/model";
import { Button, Icon, Notice } from "../ui";

const EXAMPLES = ["1", "2", "3"] as const;

type Outcome =
  | { kind: "error"; error: ApiError }
  | { kind: "noRule"; errors: string[] }
  | { kind: "done"; changed: boolean; idKept: boolean };

/** What went wrong, and what the user can do about it. */
function Failure({ outcome, changing }: { outcome: Exclude<Outcome, { kind: "done" }>; changing: boolean }) {
  const t = useT();
  if (outcome.kind === "noRule") {
    return (
      <Notice tone="warning">
        <p>{t(changing ? "prompt.noChange" : "prompt.noRule")}</p>
        {outcome.errors.length > 0 && (
          <details>
            <summary>{t("prompt.why")}</summary>
            <ul>
              {outcome.errors.map((error, i) => (
                <li key={i}>{error}</li>
              ))}
            </ul>
          </details>
        )}
      </Notice>
    );
  }
  const { error } = outcome;
  if (error.code === "ai_not_configured") {
    return (
      <Notice tone="info">
        <p>
          <strong>{t("prompt.off")}</strong> {t("prompt.off.how")}
        </p>
        <pre className="setup">{"PATTERNSTUDIO_API_AI_PROVIDER=gemini\nGEMINI_API_KEY=…"}</pre>
        <p>{t("prompt.off.rest")}</p>
      </Notice>
    );
  }
  const key = {
    invalid_rule: "prompt.fixFirst",
    invalid_literal: "prompt.fixFirst",
    regex_unsupported: "prompt.fixFirst",
    rule_too_large: "prompt.tooLarge",
    ai_provider_error: "prompt.providerFailed",
  }[error.code] as MessageKey | undefined;
  return (
    <Notice tone={key === "prompt.fixFirst" || key === "prompt.tooLarge" ? "warning" : "danger"}>
      <p>{key ? t(key) : errorText(t, error)}</p>
      {changing && <p>{t("prompt.kept")}</p>}
    </Notice>
  );
}

/**
 * The sentence box. It makes a rule when there is none (`rule` is null) and changes the current one
 * otherwise. The rule is given to `onRule` only if it can be used.
 */
export function Prompt({
  rule,
  id,
  text,
  disabled,
  actions,
  onText,
  onBusy,
  onRule,
}: {
  rule: Rule | null;
  /** The id that has to stay, for a stored rule */
  id: string | undefined;
  text: string;
  disabled: boolean;
  actions?: ReactNode;
  onText(text: string): void;
  onBusy(busy: boolean): void;
  onRule(rule: Rule): void;
}) {
  const t = useT();
  const lang = useLang();
  const box = useId();
  const input = useRef<HTMLTextAreaElement>(null);
  const [empty, setEmpty] = useState(false);
  const [outcome, setOutcome] = useState<Outcome | null>(null);
  const [abort, setAbort] = useState<AbortController | null>(null);
  const changing = rule !== null;
  const busy = abort !== null;
  const mode = changing ? "change" : "new";

  useEffect(() => () => abort?.abort(), [abort]);

  function finish(next: Outcome | null) {
    setAbort(null);
    onBusy(false);
    setOutcome(next);
  }

  async function submit(e?: FormEvent) {
    e?.preventDefault();
    if (busy || disabled) return;
    if (text.trim() === "") {
      setEmpty(true);
      input.current?.focus();
      return;
    }
    const controller = new AbortController();
    setAbort(controller);
    setOutcome(null);
    onBusy(true);
    try {
      const body = rule === null ? { text, lang } : { text, lang, rule };
      const out = await api.post<Schema<"AiOut">>("/v2/ai-generate", body, { signal: controller.signal });
      const made = out.valid ? readRule(out.rule) : null;
      if (controller.signal.aborted) return;
      if (!made) return finish({ kind: "noRule", errors: out.errors ?? [] });
      // the assistant is told to keep the id, but nothing makes it do so
      const idKept = id !== undefined && made.id !== id;
      finish({ kind: "done", changed: changing, idKept });
      onText("");
      onRule(idKept ? { ...made, id } : made);
    } catch (cause) {
      if (controller.signal.aborted) return;
      const error = cause instanceof ApiError ? cause : new ApiError(0, "unknown", String(cause));
      finish({ kind: "error", error });
    }
  }

  function onKeyDown(e: KeyboardEvent) {
    if (e.key !== "Enter" || e.shiftKey || e.nativeEvent.isComposing || e.keyCode === 229) return;
    e.preventDefault();
    void submit();
  }

  return (
    <form className="prompt" onSubmit={submit} noValidate aria-label={t(`prompt.${mode}.label`)}>
      <label htmlFor={box}>
        <Icon name="spark" />
        {t(`prompt.${mode}.label`)}
      </label>
      <textarea
        id={box}
        ref={input}
        rows={2}
        value={text}
        maxLength={2000}
        readOnly={busy}
        placeholder={t(`prompt.${mode}.placeholder`)}
        aria-invalid={empty || undefined}
        aria-describedby={empty ? `${box}-error` : undefined}
        onChange={(e) => {
          onText(e.target.value);
          setEmpty(false);
        }}
        onKeyDown={onKeyDown}
      />
      {empty && (
        <p className="field-error" id={`${box}-error`} role="alert">
          <Icon name="warning" />
          {t("prompt.empty")}
        </p>
      )}
      <div className="prompt-foot">
        <div className="examples">
          <span className="muted small">{t("prompt.examples")}</span>
          {EXAMPLES.map((n) => (
            <button
              type="button"
              key={n}
              className="example"
              disabled={busy || disabled}
              onClick={() => {
                onText(t(`prompt.${mode}.example${n}`));
                setEmpty(false);
                input.current?.focus();
              }}
            >
              {t(`prompt.${mode}.example${n}`)}
            </button>
          ))}
        </div>
        <div className="row end">
          {busy ? (
            <Button
              variant="ghost"
              onClick={() => {
                abort.abort();
                finish(null);
                input.current?.focus();
              }}
            >
              {t("action.cancel")}
            </Button>
          ) : (
            actions
          )}
          <Button type="submit" variant={changing ? "secondary" : "primary"} busy={busy} disabled={disabled}>
            {t(busy ? "prompt.busy" : `prompt.${mode}.action`)}
          </Button>
        </div>
      </div>
      {outcome?.kind === "done" ? (
        <Notice tone="success">
          {t(outcome.changed ? "prompt.changed" : "prompt.made")} {outcome.idKept && t("prompt.idKept")}
        </Notice>
      ) : (
        outcome && <Failure outcome={outcome} changing={changing} />
      )}
    </form>
  );
}
