import { errorText, useT } from "../i18n";
import type { Path } from "../rule/model";
import { Badge, Button, Card, Icon, Notice } from "../ui";
import type { Problem } from "./problems";
import type { Check } from "./useCheck";

/** The server marks names and values with backticks. */
function Marked({ text }: { text: string }) {
  return text.split("`").map((part, i) => (i % 2 === 1 ? <code key={i}>{part}</code> : part));
}

function ProblemList({
  title,
  tone,
  items,
  onOpen,
}: {
  title: string;
  tone: "danger" | "warning";
  items: Problem[];
  onOpen(path: Path): void;
}) {
  const t = useT();
  if (items.length === 0) return null;
  return (
    <div className={`problems ${tone}`}>
      <h3>
        <Icon name="warning" />
        {title}
      </h3>
      <ul>
        {items.map(({ message, place, block }, i) => (
          <li key={i}>
            {message}
            {(place || block) && (
              <span className="row tight">
                {place && <code>{place}</code>}
                {block && (
                  <Button variant="ghost" onClick={() => onOpen(block)}>
                    {t("explain.show")}
                  </Button>
                )}
              </span>
            )}
          </li>
        ))}
      </ul>
    </div>
  );
}

export function Explain({
  check,
  paused,
  problems,
  unfinished,
  onOpen,
}: {
  check: Check;
  /** There is nothing to check: the JSON cannot be read */
  paused: boolean;
  problems: Problem[];
  /** Parts to complete, and the warnings of the server */
  unfinished: Problem[];
  onOpen(path: Path): void;
}) {
  const t = useT();
  const { result, explanation, error, current } = check;
  function stateNow() {
    if (paused) return "paused";
    if (!current) return "checking";
    if (error) return "failed";
    if (!result?.valid) return "invalid";
    return unfinished.length > 0 ? "warnings" : "valid";
  }
  const state = stateNow();
  const tone = {
    paused: "neutral",
    checking: "neutral",
    failed: "danger",
    invalid: "danger",
    warnings: "warning",
    valid: "success",
  } as const;
  return (
    <Card title={t("explain.title")}>
      <p role="status">
        <Badge tone={tone[state]}>{t(`explain.${state}`)}</Badge>
      </p>
      {current && error && error.code !== "network" && ( // the shell says that the server is gone
        <Notice tone="danger" actions={<Button onClick={check.again}>{t("action.retry")}</Button>}>
          {errorText(t, error)}
        </Notice>
      )}
      {!error && (
        <div className={`explanation stack ${current ? "" : "stale"}`}>
          <ProblemList title={t("explain.problems")} tone="danger" items={problems} onOpen={onOpen} />
          <ProblemList title={t("explain.warningList")} tone="warning" items={unfinished} onOpen={onOpen} />
          {explanation && (
            <>
              <p className="summary">
                <Marked text={explanation.summary} />
              </p>
              {explanation.steps.length > 1 && (
                <details>
                  <summary>{t("explain.steps")}</summary>
                  <ul className="explain-steps">
                    {explanation.steps.map((step, i) => (
                      <li key={i} style={{ paddingInlineStart: `${/^ */.exec(step)![0].length / 2}rem` }}>
                        <Marked text={step.trimStart()} />
                      </li>
                    ))}
                  </ul>
                </details>
              )}
              {explanation.notes.length > 0 && (
                <details>
                  <summary>{t("explain.notes")}</summary>
                  <ul>
                    {explanation.notes.map((note, i) => (
                      <li key={i}>
                        <Marked text={note} />
                      </li>
                    ))}
                  </ul>
                </details>
              )}
            </>
          )}
          {!explanation && problems.length > 0 && <p className="muted small">{t("explain.afterFix")}</p>}
        </div>
      )}
    </Card>
  );
}
