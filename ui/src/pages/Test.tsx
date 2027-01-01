import { useDeferredValue, useEffect, useMemo, useRef, useState } from "react";
import { api, ApiError, type Schema, toJson } from "../api/client";
import { useLoad } from "../api/useLoad";
import { Duration, focusUnfinished } from "../editor/blocks/inputs";
import { toProblems } from "../editor/problems";
import { errorText, formatNumber, formatTime, useLang, useT } from "../i18n";
import { syntaxText } from "../i18n/syntax";
import { describePattern } from "../rule/describe";
import {
  exampleEvents,
  lastTime,
  type ReadEvents,
  readEvents,
  splitStreams,
  streamsOf,
  waitOf,
  wrap,
  writeEvents,
} from "../rule/events";
import { type Num, readRule, type Rule } from "../rule/model";
import { isBlank, isDirty, useDraft } from "../state/draft";
import { live, type Refusal, type Sending, useLive } from "../state/live";
import { href } from "../state/route";
import { useCan } from "../state/session";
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

function RejectedEvents({ items, cut = false }: { items: Refusal[]; cut?: boolean }) {
  const t = useT();
  if (items.length === 0) return null;
  const shown = items.slice(0, 20);
  return (
    <div className="problems warning">
      <h3>{t("test.rejected")}</h3>
      <ul>
        {shown.map(({ index, reason }) => (
          <li key={index}>{t("test.rejected.item", { n: index + 1, reason: reason ?? t("live.tooLarge") })}</li>
        ))}
        {items.length > shown.length && <li>{t("test.rejected.more", { n: items.length - shown.length })}</li>}
        {cut && <li>{t("test.rejected.many")}</li>}
      </ul>
    </div>
  );
}

/* --- the result --- */

/** Events whose field has another type than a condition of the rule compares */
interface Mismatch {
  /** The node of the rule, such as `pattern.steps.0.event` */
  path: string;
  field: string;
  expected: string;
  got: string;
  events: number;
}

interface DryRun {
  matches: Alert[];
  event_errors: Refusal[];
  stats: Record<string, unknown>;
  /** Left out by a server older than 3.0 */
  type_mismatches?: Mismatch[];
}

const TYPES = ["number", "string", "boolean", "array", "object"] as const;

function TypeMismatches({ items }: { items: Mismatch[] }) {
  const t = useT();
  const lang = useLang();
  if (items.length === 0) return null;
  const type = (name: string) =>
    (TYPES as readonly string[]).includes(name) ? t(`test.type.${name as (typeof TYPES)[number]}`) : name;
  return (
    <div className="problems warning">
      <h3>{t("test.mismatch")}</h3>
      <p>{t("test.mismatch.text")}</p>
      <ul>
        {items.map(({ path, field, expected, got, events }, i) => {
          const values = { field, expected: type(expected), got: type(got), n: formatNumber(lang, events) };
          const text = t(events === 1 ? "test.mismatch.one" : "test.mismatch.many", values);
          const step = /^pattern\.steps\.(\d+)\./.exec(path)?.[1];
          return (
            <li key={i}>{step === undefined ? text : t("test.mismatch.step", { n: Number(step) + 1, text })}</li>
          );
        })}
      </ul>
    </div>
  );
}

type Outcome = { kind: "result"; result: DryRun } | { kind: "error"; error: ApiError } | { kind: "tooMany"; n: number; max: number };

const FIRST_ALERTS = 20;

function Result({ result }: { result: DryRun }) {
  const t = useT();
  const lang = useLang();
  const [count, setCount] = useState(FIRST_ALERTS);
  const { matches, event_errors, stats, type_mismatches = [] } = result;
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
                  : "test.result.none.why",
            )}
          </p>
        </Notice>
      )}
      {(stats.matches_truncated === true || stats.response_truncated === true) && (
        <Notice tone="warning">{t("test.result.truncated")}</Notice>
      )}
      <RejectedEvents items={event_errors} cut={stats.event_errors_truncated === true} />
      <TypeMismatches items={type_mismatches} />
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

/** The codes of a refused rule whose details name the places of its problems */
const RULE_PROBLEMS = ["invalid_rule", "invalid_literal", "regex_unsupported"];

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
    RULE_PROBLEMS.includes(error.code) && Array.isArray(error.details)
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

/** The events of the box and the stream of each one */
interface Input {
  events: unknown[];
  streams: string[];
}

/** Older events than this are worth a word before they go to the live server. */
const OLD_MS = 5 * 60_000;

function Live({
  page,
  unsaved,
  off,
  limits,
  read,
  refresh,
}: {
  /** What the page has now: the result of a send is for that */
  page: string;
  unsaved: boolean;
  off: boolean;
  limits: Limits;
  /** The events of the box, or `null` after saying what is wrong with them */
  read(): Input | null;
  /** If the box has an example: writes it again with the current time. */
  refresh: (() => Input) | null;
}) {
  const t = useT();
  const lang = useLang();
  const [asking, setAsking] = useState<(Input & { rest: boolean }) | null>(null);
  const sending = useLive();
  useEffect(() => live.seen(page), [page, sending]);
  const shown = sending && (sending.seenWith ?? page) === page ? sending : null;
  const running = shown?.state === "running";

  function send(input: Input) {
    setAsking(null);
    live.send({
      ...(refresh?.() ?? input),
      limits: { events: limits.max_ingest_batch, bytes: limits.max_body_bytes },
    });
  }
  function ask() {
    const input = read();
    if (input) setAsking({ ...input, rest: false });
  }

  const rest = ({ events, streams, done }: Sending) => ({
    events: events.slice(done),
    streams: streams.slice(done),
    rest: true,
  });
  const numbers = (values: Record<string, number>) =>
    Object.fromEntries(Object.entries(values).map(([k, v]) => [k, formatNumber(lang, v)]));
  const seeAlerts = <ButtonLink href={href({ name: "alerts" })}>{t("live.see")}</ButtonLink>;
  const total = shown?.events.length ?? 0;
  const example = asking !== null && !asking.rest && refresh !== null;
  const newest = asking ? lastTime(asking.events) : 0;
  // without times of their own the events count as 0, 1, 2…
  const old = asking !== null && !example && newest >= asking.events.length && Date.now() - newest > OLD_MS;
  return (
    <section className="card live" aria-labelledby="live-title">
      <header>
        <h2 id="live-title">{t("live.title")}</h2>
      </header>
      <p>{t("live.text")}</p>
      {unsaved && <p className="muted">{t("live.unsaved")}</p>}
      {off && <p className="muted">{t("live.off")}</p>}
      <div className="row">
        <Button icon="send" busy={running} onClick={ask}>
          {t("live.send")}
        </Button>
        {running && <span className="muted">{t("live.progress", numbers({ done: shown.done, n: total }))}</span>}
      </div>
      {shown?.state === "done" && (
        <Notice tone={shown.accepted > 0 ? "success" : "warning"} actions={seeAlerts}>
          {t("live.done", numbers({ n: shown.accepted }))}
        </Notice>
      )}
      {shown?.state === "stopped" && (
        <Notice
          tone="danger"
          actions={
            <>
              <Button onClick={() => setAsking(rest(shown))}>
                {t("live.rest")}
              </Button>
              {shown.accepted > 0 && seeAlerts}
            </>
          }
        >
          <p>{t("live.stopped", numbers({ done: shown.done, n: total, accepted: shown.accepted }))}</p>
          {shown.error && <p>{errorText(t, shown.error)}</p>}
          {shown.error?.status === 0 && <p>{t("live.unknown", numbers({ from: shown.done + 1 }))}</p>}
        </Notice>
      )}
      {shown && !running && <RejectedEvents items={shown.rejected} />}
      {asking && (
        <ConfirmDialog
          title={t("live.confirm.title")}
          confirm={t("live.confirm.send")}
          onConfirm={() => {
            if (!asking.rest) return send(asking);
            setAsking(null);
            live.resume();
          }}
          onCancel={() => setAsking(null)}
        >
          <p>
            {t("live.confirm.text", {
              n: formatNumber(lang, asking.events.length),
              stream: [...new Set(asking.streams)].join(", "),
            })}
          </p>
          {example && <p>{t("live.confirm.example")}</p>}
          {old && <p>{t("live.confirm.old", { time: formatTime(lang, newest) })}</p>}
          {asking.rest && sending?.error?.status === 0 && <p>{t("live.confirm.twice")}</p>}
          <p>{t("live.text")}</p>
        </ConfirmDialog>
      )}
    </section>
  );
}

/* --- the page --- */

const WRAPPED = '{"stream": "…", "event": {…}}';

function EventErrors({ read, empty, noStream }: { read: ReadEvents; empty: boolean; noStream: number[] }) {
  const t = useT();
  if (empty) return t("test.events.missing");
  const shown = read.errors.slice(0, 5);
  if (shown.length === 0 && noStream.length > 0) {
    return t("test.events.noStream", { n: noStream[0]! + 1, example: WRAPPED });
  }
  return (
    <span>
      {shown.map(({ line, cause }) => (
        <span className="line" key={line}>
          {line === null
            ? t("test.events.list", { message: syntaxText(t, cause) })
            : t("test.events.line", { line, message: syntaxText(t, cause) })}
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
  const { text, example: last } = useTrial();
  const example = last?.text === text ? last : null;
  const now = useDraft();
  const ingest = useCan("ingest"); // sending to the live server; the dry-run needs read only
  const { rule } = subject;
  const health = useLoad<Schema<"HealthOut">>("/v2/health");
  const limits: Limits = { ...DEFAULTS, ...health.data?.limits };

  const streams = useMemo(() => streamsOf(rule), [rule]);
  const several = streams.length > 1; // then each event says its own
  const usualWait = useMemo(() => waitOf(rule), [rule]);
  const [wait, setWait] = useState<Num | null>(null); // `null`: what the rule needs

  const [checked, setChecked] = useState(false); // whether to say what is wrong with the events
  const [outcome, setOutcome] = useState<Outcome | null>(null);
  const [running, setRunning] = useState(false);
  const abort = useRef<AbortController>(null);
  const box = useRef<HTMLTextAreaElement>(null);
  const waitBox = useRef<HTMLDivElement>(null);

  // by its content: a stored rule is another object each time that the page loads the list
  const ruleText = useMemo(() => toJson(rule), [rule]);
  const exampleRule = useMemo(() => example && toJson(example.rule), [example]);
  const page = `${subject.id ?? ""}\n${ruleText}\n${text}`;

  const later = useDeferredValue(text);
  const read = useMemo(() => readEvents(later), [later]);
  const noStream = useMemo(() => (several ? splitStreams(read.events).wrong : []), [several, read]);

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

  function makeExample(its: Rule) {
    const { events, sure } = exampleEvents(its, Date.now());
    const input: Input = { events: events.map((e) => e.event), streams: events.map((e) => e.stream) };
    return { input, sure, text: writeEvents(several ? events.map(wrap) : input.events) };
  }

  function load() {
    const { sure, text: made } = makeExample(rule);
    const before = example?.before ?? text; // the user's own, not an example
    write(made);
    trial.change({ example: { text: made, rule, before, sure } });
  }

  /** The example in the box, with times up to now. */
  function refresh(): Input {
    const { input, text: made } = makeExample(example!.rule);
    write(made);
    trial.change({ example: { ...example!, text: made } });
    return input;
  }

  function readBox(): Input | null {
    const { events: items, errors } = readEvents(text);
    if (errors.length === 0 && items.length > 0) {
      if (!several) return { events: items, streams: items.map(() => streams[0]!) };
      const { wrong, ...input } = splitStreams(items);
      if (wrong.length === 0) return input;
    }
    setChecked(true);
    box.current?.focus();
    return null;
  }

  async function run() {
    if (focusUnfinished(waitBox.current)) return;
    const input = readBox();
    if (!input) return;
    const { events } = input;
    forget();
    if (events.length > limits.max_dryrun_events) {
      setOutcome({ kind: "tooMany", n: events.length, max: limits.max_dryrun_events });
      return;
    }
    const body = {
      // a new rule can be tried before it has an id
      ...(subject.id === null ? { rule: rule.id === "" ? { ...rule, id: "draft" } : rule } : { rule_id: subject.id }),
      events,
      ...(several ? { streams: input.streams } : { stream: streams[0]! }),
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

  const wrong = checked && later === text && (read.errors.length > 0 || read.events.length === 0 || noStream.length > 0);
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
            {several && <Notice>{t("test.streams", { example: WRAPPED })}</Notice>}
            <Field
              label={t("test.events.label")}
              hint={t("test.events.hint")}
              error={wrong && <EventErrors read={read} empty={text.trim() === ""} noStream={noStream} />}
            >
              {(control) => (
                <textarea
                  {...control}
                  ref={box}
                  className="code events-box"
                  spellCheck={false}
                  wrap="off"
                  placeholder={several ? WRAPPED : '{"temperature": 72}\n{"temperature": 91}'}
                  value={text}
                  onChange={(e) => write(e.target.value)}
                />
              )}
            </Field>
            {example && exampleRule === ruleText && (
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
                {t(example.sure ? "test.example.loaded" : "test.example.unsure")}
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
            <Result result={outcome.result} />
          ) : outcome ? (
            <Failure outcome={outcome} rule={rule} />
          ) : running ? (
            <Loading />
          ) : (
            <p className="muted">{t("test.result.empty")}</p>
          )}
        </Card>
      </div>
      {ingest && (
        <Live
          unsaved={unsaved}
          off={!unsaved && rule.enabled === false}
          limits={limits}
          read={readBox}
          page={page}
          refresh={example && refresh}
        />
      )}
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
  // the chosen rule is gone or does not run
  const instead = !waiting && ruleId !== null && found?.id !== ruleId && rule ? rule : null;

  return (
    <>
      <PageHeader title={t("nav.test")} intro={t("test.intro")} />
      <div className="stack">
        <LoadError error={list.error} retry={list.reload} />
        {instead && (
          <Notice
            tone="warning"
            actions={
              <Button onClick={() => trial.change({ ruleId: found?.id ?? null })}>{t("test.rule.useThis")}</Button>
            }
          >
            {t("test.rule.gone", { id: ruleId ?? "", name: found?.name ?? (instead.name || t("page.rule-new")) })}
          </Notice>
        )}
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
