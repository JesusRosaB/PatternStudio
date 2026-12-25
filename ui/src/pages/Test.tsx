import { useDeferredValue, useEffect, useMemo, useRef, useState } from "react";
import { api, ApiError, type Schema, toJson } from "../api/client";
import { useLoad } from "../api/useLoad";
import { Duration, focusUnfinished } from "../editor/blocks/inputs";
import { toProblems } from "../editor/problems";
import { errorText, formatNumber, useLang, useT } from "../i18n";
import { describePattern } from "../rule/describe";
import { exampleEvents, lastTime, type ReadEvents, readEvents, splitBatches, streamsOf, waitOf, writeEvents } from "../rule/events";
import { type Num, readRule, type Rule } from "../rule/model";
import { isBlank, isDirty, useDraft } from "../state/draft";
import { href } from "../state/route";
import { trial, useTrial } from "../state/trial";
import {
  Button,
  ButtonLink,
  Card,
  ConfirmDialog,
  EmptyState,
  Field,
  Loading,
  Notice,
  PageHeader,
} from "../ui";
import { type Alert, AlertItem } from "./AlertItem";
import { LoadError } from "./LoadError";
import { ALL_RULES, identity } from "./rule-paths";

type Limits = Schema<"HealthOut">["limits"];
type Rejection = { index: number; reason: string };

/** What the server enforces unless its settings say otherwise, in case it does not tell. */
const DEFAULTS: Limits = {
  max_ingest_batch: 1000,
  max_body_bytes: 1_048_576,
  max_event_bytes: 65_536,
  max_dryrun_events: 10_000,
};

/** The rule under test: the one in the editor, or a stored one. */
interface Subject {
  /** `null`: the rule in the editor */
  id: string | null;
  rule: Rule;
}

function RejectedEvents({ items, cut = false }: { items: Rejection[]; cut?: boolean }) {
  const t = useT();
  if (items.length === 0) return null;
  const shown = items.slice(0, 20);
  return (
    <div className="problems warning">
      <h3>{t("test.rejected")}</h3>
      <ul>
        {shown.map(({ index, reason }) => (
          <li key={index}>{t("test.rejected.item", { n: index + 1, reason })}</li>
        ))}
        {items.length > shown.length && <li>{t("test.rejected.more", { n: items.length - shown.length })}</li>}
        {cut && <li>{t("test.rejected.many")}</li>}
      </ul>
    </div>
  );
}

/* --- the result --- */

interface DryRun {
  matches: Alert[];
  event_errors: Rejection[];
  stats: Record<string, unknown>;
}

type Outcome = { kind: "result"; result: DryRun } | { kind: "error"; error: ApiError } | { kind: "tooMany"; n: number; max: number };

const FIRST_ALERTS = 20;

function Result({ result, several }: { result: DryRun; several: boolean }) {
  const t = useT();
  const lang = useLang();
  const [count, setCount] = useState(FIRST_ALERTS);
  const { matches, event_errors, stats } = result;
  const n = matches.length;
  return (
    <>
      {n > 0 ? (
        <Notice tone="success">
          {n === 1 ? t("test.result.one") : t("test.result.many", { n: formatNumber(lang, n) })}
        </Notice>
      ) : (
        <Notice>
          <p>
            <strong>{t("test.result.none")}</strong>
          </p>
          <p>
            {t(
              stats.events_processed === 0
                ? "test.result.noneRead"
                : stats.hint
                  ? "test.result.hint"
                  : several
                    ? "test.result.none.streams"
                    : "test.result.none.why",
            )}
          </p>
        </Notice>
      )}
      {(stats.matches_truncated === true || stats.response_truncated === true) && (
        <Notice tone="warning">{t("test.result.truncated")}</Notice>
      )}
      <RejectedEvents items={event_errors} cut={stats.event_errors_truncated === true} />
      {n > 0 && (
        <ol className="list plain alerts">
          {matches.slice(0, count).map((alert, i) => (
            <AlertItem key={i} alert={alert} start={i === 0} />
          ))}
        </ol>
      )}
      {n > count && (
        <div className="row">
          <Button onClick={() => setCount(count + 100)}>{t("test.result.more")}</Button>
        </div>
      )}
    </>
  );
}

function Failure({ outcome, rule }: { outcome: Exclude<Outcome, { kind: "result" }>; rule: Rule }) {
  const t = useT();
  const lang = useLang();
  if (outcome.kind === "tooMany") {
    const { n, max } = outcome;
    return (
      <Notice tone="danger">
        {t("test.events.tooMany", { n: formatNumber(lang, n), max: formatNumber(lang, max) })}
      </Notice>
    );
  }
  const { error } = outcome;
  const problems =
    error.code === "invalid_rule" && Array.isArray(error.details)
      ? toProblems(t, rule, error.details as Record<string, string>[])
      : [];
  return (
    <Notice tone="danger">
      <p>{errorText(t, error, "test")}</p>
      {problems.length > 0 && (
        <ul>
          {problems.map(({ message }, i) => (
            <li key={i}>{message}</li>
          ))}
        </ul>
      )}
    </Notice>
  );
}

/* --- the live server --- */

type Sending =
  | { state: "running"; done: number; total: number }
  | { state: "done" | "stopped"; done: number; total: number; accepted: number; rejected: Rejection[]; error: ApiError | null };

function Live({
  stream,
  unsaved,
  off,
  limits,
  read,
}: {
  stream: string;
  unsaved: boolean;
  off: boolean;
  limits: Limits;
  /** The events of the box, or `null` after saying what is wrong with them */
  read(): unknown[] | null;
}) {
  const t = useT();
  const lang = useLang();
  const [asking, setAsking] = useState<unknown[] | null>(null);
  const [sending, setSending] = useState<Sending | null>(null);
  const abort = useRef<AbortController>(null);
  useEffect(() => () => abort.current?.abort(), []);

  async function send(events: unknown[]) {
    setAsking(null);
    const { signal } = (abort.current = new AbortController());
    const total = events.length;
    let done = 0;
    let accepted = 0;
    const rejected: Rejection[] = [];
    setSending({ state: "running", done, total });
    const batches = splitBatches(stream, events, { events: limits.max_ingest_batch, bytes: limits.max_body_bytes });
    for (const batch of batches) {
      try {
        const answer = await api.post<Schema<"IngestOut">>("/v2/events", { stream, events: batch.events }, { signal });
        accepted += answer.accepted;
        rejected.push(...answer.rejected.map((r) => ({ index: batch.start + r.index, reason: r.reason })));
        done += batch.events.length;
        setSending({ state: "running", done, total });
      } catch (cause) {
        if (!signal.aborted) setSending({ state: "stopped", done, total, accepted, rejected, error: cause as ApiError });
        return;
      }
    }
    setSending({ state: "done", done, total, accepted, rejected, error: null });
  }

  const numbers = (values: Record<string, number>) =>
    Object.fromEntries(Object.entries(values).map(([k, v]) => [k, formatNumber(lang, v)]));
  const seeAlerts = <ButtonLink href={href({ name: "alerts" })}>{t("live.see")}</ButtonLink>;
  return (
    <section className="card live" aria-labelledby="live-title">
      <header>
        <h2 id="live-title">{t("live.title")}</h2>
      </header>
      <p>{t("live.text")}</p>
      {unsaved && <p className="muted">{t("live.unsaved")}</p>}
      {off && <p className="muted">{t("live.off")}</p>}
      <div className="row">
        <Button icon="send" busy={sending?.state === "running"} onClick={() => setAsking(read())}>
          {t("live.send")}
        </Button>
        {sending?.state === "running" && (
          <span className="muted">{t("live.progress", numbers({ done: sending.done, n: sending.total }))}</span>
        )}
      </div>
      {sending?.state === "done" && (
        <Notice tone={sending.accepted > 0 ? "success" : "warning"} actions={seeAlerts}>
          {t("live.done", numbers({ n: sending.accepted }))}
        </Notice>
      )}
      {sending?.state === "stopped" && (
        <Notice tone="danger" actions={sending.accepted > 0 && seeAlerts}>
          <p>{t("live.stopped", numbers({ done: sending.done, n: sending.total, accepted: sending.accepted }))}</p>
          {sending.error && <p>{errorText(t, sending.error)}</p>}
          {sending.error?.status === 0 && <p>{t("live.unknown", numbers({ from: sending.done + 1 }))}</p>}
        </Notice>
      )}
      {sending && sending.state !== "running" && <RejectedEvents items={sending.rejected} />}
      {asking && (
        <ConfirmDialog
          title={t("live.confirm.title")}
          confirm={t("live.confirm.send")}
          onConfirm={() => void send(asking)}
          onCancel={() => setAsking(null)}
        >
          <p>{t("live.confirm.text", { n: formatNumber(lang, asking.length), stream })}</p>
          <p>{t("live.text")}</p>
        </ConfirmDialog>
      )}
    </section>
  );
}

/* --- the page --- */

function EventErrors({ read, empty }: { read: ReadEvents; empty: boolean }) {
  const t = useT();
  if (empty) return t("test.events.missing");
  const shown = read.errors.slice(0, 5);
  return (
    <span>
      {shown.map(({ line, message }) => (
        <span className="line" key={line}>
          {line === null ? t("test.events.list", { message }) : t("test.events.line", { line, message })}
        </span>
      ))}
      {read.errors.length > shown.length && t("test.events.moreErrors", { n: read.errors.length - shown.length })}
    </span>
  );
}

function Trial({
  subject,
  stored,
  draftRule,
}: {
  subject: Subject;
  stored: { id: string; name: string; invalid: boolean }[];
  /** The rule in the editor */
  draftRule: Rule | null;
}) {
  const t = useT();
  const lang = useLang();
  const { text, example } = useTrial();
  const now = useDraft();
  const { rule } = subject;
  const health = useLoad<Schema<"HealthOut">>("/v2/health");
  const limits: Limits = { ...DEFAULTS, ...health.data?.limits };

  const streams = useMemo(() => streamsOf(rule), [rule]);
  const [chosen, setChosen] = useState<string | null>(null);
  const stream = chosen !== null && streams.includes(chosen) ? chosen : streams[0]!;
  const usualWait = useMemo(() => waitOf(rule), [rule]);
  const [wait, setWait] = useState<Num | null>(null); // `null`: what the rule needs

  const [checked, setChecked] = useState(false); // whether to say what is wrong with the events
  const [outcome, setOutcome] = useState<Outcome | null>(null);
  const [running, setRunning] = useState(false);
  const abort = useRef<AbortController>(null);
  const box = useRef<HTMLTextAreaElement>(null);
  const waitBox = useRef<HTMLDivElement>(null);

  const later = useDeferredValue(text);
  const read = useMemo(() => readEvents(later), [later]);

  function forget() {
    abort.current?.abort();
    setRunning(false);
    setOutcome(null);
  }
  useEffect(() => {
    setWait(null);
    return forget;
  }, [rule]);

  function write(next: string) {
    trial.change({ text: next });
    setChecked(false);
    forget();
  }

  function load() {
    const { events, sure } = exampleEvents(rule, Date.now());
    // of `any_of` the example has one part, which can be of another stream
    const from = events.some((e) => e.stream === stream) ? stream : (events[0]?.stream ?? stream);
    const made = writeEvents(events.filter((e) => e.stream === from).map((e) => e.event));
    setChosen(from);
    const before = example?.text === text ? example.before : text; // the user's own, not an example
    write(made);
    trial.change({ example: { text: made, rule, before, sure } });
  }

  function readBox(): unknown[] | null {
    const found = readEvents(text);
    if (found.errors.length === 0 && found.events.length > 0) return found.events;
    setChecked(true);
    box.current?.focus();
    return null;
  }

  async function run() {
    if (focusUnfinished(waitBox.current)) return;
    const events = readBox();
    if (!events) return;
    forget();
    if (events.length > limits.max_dryrun_events) {
      setOutcome({ kind: "tooMany", n: events.length, max: limits.max_dryrun_events });
      return;
    }
    const body = {
      // a new rule can be tried before it has an id
      ...(subject.id === null ? { rule: rule.id === "" ? { ...rule, id: "draft" } : rule } : { rule_id: subject.id }),
      events,
      stream,
      ...(usualWait === null
        ? {}
        : { final_watermark_ms: lastTime(events) + Number(String(wait ?? usualWait)) }),
    };
    // the server may close the connection instead of answering
    if (new TextEncoder().encode(toJson(body)).length > limits.max_body_bytes) {
      setOutcome({ kind: "error", error: new ApiError(413, "payload_too_large", "") });
      return;
    }
    const { signal } = (abort.current = new AbortController());
    setRunning(true);
    try {
      const result = await api.post<DryRun>("/v2/dry-run", body, { signal });
      if (!signal.aborted) setOutcome({ kind: "result", result });
    } catch (cause) {
      if (!signal.aborted) setOutcome({ kind: "error", error: cause as ApiError });
    }
    if (!signal.aborted) setRunning(false);
  }

  const wrong = checked && later === text && (read.errors.length > 0 || read.events.length === 0);
  const unsaved = subject.id === null && isDirty(now);
  const editorRoute = subject.id ?? now.base?.id;
  const draftName = draftRule && (draftRule.name.trim() || draftRule.id || t("page.rule-new"));
  return (
    <div className="test-page">
      <div className="test-columns">
        <div className="stack">
          <Card>
            <div className="toolbar">
              <Field label={t("test.rule")}>
                {(control) => (
                  <select
                    {...control}
                    value={subject.id ?? ""}
                    onChange={(e) => trial.change({ ruleId: e.target.value || null })}
                  >
                    {draftName && (
                      <option value="">
                        {t(isDirty(now) ? "test.rule.draftUnsaved" : "test.rule.draft", { name: draftName })}
                      </option>
                    )}
                    <optgroup label={t("test.rule.stored")}>
                      {stored.map(({ id, name, invalid }) => (
                        <option key={id} value={id} disabled={invalid}>
                          {name}
                        </option>
                      ))}
                    </optgroup>
                  </select>
                )}
              </Field>
              <ButtonLink
                icon="edit"
                href={href(editorRoute === undefined ? { name: "rule-new" } : { name: "rule", id: editorRoute })}
              >
                {t("test.rule.open")}
              </ButtonLink>
            </div>
            <p className="muted small clip">{describePattern(t, rule.pattern)}</p>
            {subject.id === null && now.text !== null && <Notice tone="warning">{t("test.rule.brokenJson")}</Notice>}
          </Card>
          <Card
            title={t("test.events")}
            actions={
              <Button icon="spark" onClick={load}>
                {t("test.example")}
              </Button>
            }
          >
            {streams.length > 1 && (
              <>
                <Notice>{t("test.streams")}</Notice>
                <Field label={t("test.stream")}>
                  {(control) => (
                    <select
                      {...control}
                      value={stream}
                      onChange={(e) => {
                        setChosen(e.target.value);
                        forget();
                      }}
                    >
                      {streams.map((name) => (
                        <option key={name}>{name}</option>
                      ))}
                    </select>
                  )}
                </Field>
              </>
            )}
            <Field
              label={t("test.events.label")}
              hint={t("test.events.hint")}
              error={wrong && <EventErrors read={read} empty={text.trim() === ""} />}
            >
              {(control) => (
                <textarea
                  {...control}
                  ref={box}
                  className="code events-box"
                  spellCheck={false}
                  wrap="off"
                  placeholder={'{"temperature": 72}\n{"temperature": 91}'}
                  value={text}
                  onChange={(e) => write(e.target.value)}
                />
              )}
            </Field>
            {example && example.text === text && example.rule === rule && (
              <Notice
                tone={example.sure ? "info" : "warning"}
                actions={
                  example.before.trim() !== "" && (
                    <Button
                      variant="ghost"
                      icon="undo"
                      onClick={() => {
                        write(example.before);
                        trial.change({ example: null });
                      }}
                    >
                      {t("test.example.undo")}
                    </Button>
                  )
                }
              >
                {t(example.sure && streams.length === 1 ? "test.example.loaded" : "test.example.unsure")}
              </Notice>
            )}
            {usualWait !== null && (
              <div className="stack tight" ref={waitBox}>
                <Duration
                  label={t("test.wait")}
                  value={wait ?? usualWait}
                  onChange={(ms) => {
                    setWait(ms);
                    forget();
                  }}
                />
                <p className="field-hint">{t("test.wait.hint")}</p>
              </div>
            )}
            <div className="toolbar">
              <Button variant="primary" icon="test" busy={running} onClick={() => void run()}>
                {t("test.run")}
              </Button>
              <span className="muted small">
                {t("test.events.count", { n: formatNumber(lang, read.events.length) })}
              </span>
            </div>
          </Card>
        </div>
        <Card title={t("test.result")}>
          {outcome?.kind === "result" ? (
            <Result result={outcome.result} several={streams.length > 1} />
          ) : outcome ? (
            <Failure outcome={outcome} rule={rule} />
          ) : running ? (
            <Loading />
          ) : (
            <p className="muted">{t("test.result.empty")}</p>
          )}
        </Card>
      </div>
      <Live
        stream={stream}
        unsaved={unsaved}
        off={!unsaved && rule.enabled === false}
        limits={limits}
        read={readBox}
      />
    </div>
  );
}

export function Test() {
  const t = useT();
  const now = useDraft();
  const { ruleId } = useTrial();
  const list = useLoad<Schema<"RuleListOut">>(ALL_RULES);
  const draftRule = isBlank(now) ? null : now.rule;

  const stored = useMemo(
    () =>
      (list.data?.rules ?? []).flatMap((s) => {
        const who = identity(s);
        const rule = readRule(s.rule);
        return who.id === "" ? [] : [{ ...who, rule, invalid: s.invalid !== null || rule === null }];
      }),
    [list.data],
  );
  const usable = stored.filter((s) => !s.invalid);
  // the chosen one, else that of the editor, else the first one
  const found = usable.find((s) => s.id === ruleId) ?? (draftRule ? undefined : usable[0]);
  const waiting = !list.data && !list.error && (ruleId !== null || !draftRule);
  const rule = found?.rule ?? draftRule;

  return (
    <>
      <PageHeader title={t("nav.test")} intro={t("test.intro")} />
      <div className="stack">
        <LoadError error={list.error} retry={list.reload} />
        {waiting ? (
          <Loading />
        ) : rule ? (
          <Trial subject={{ id: found?.id ?? null, rule }} stored={stored} draftRule={draftRule} />
        ) : (
          !list.error && (
            <EmptyState
              icon="test"
              title={t("test.empty")}
              actions={
                <ButtonLink variant="primary" icon="plus" href={href({ name: "rule-new" })}>
                  {t("rules.empty.action")}
                </ButtonLink>
              }
            >
              {t("test.empty.text")}
            </EmptyState>
          )
        )}
      </div>
    </>
  );
}
