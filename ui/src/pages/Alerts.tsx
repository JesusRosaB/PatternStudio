import { useEffect, useMemo, useRef, useState } from "react";
import type { Schema } from "../api/client";
import { type StreamState, streamAlerts } from "../api/sse";
import { useLoad } from "../api/useLoad";
import { type MessageKey, useT } from "../i18n";
import { SEVERITIES, type Severity } from "../rule/model";
import { href } from "../state/route";
import { Badge, Button, ButtonLink, EmptyState, Field, Loading, Notice, PageHeader, type Tone } from "../ui";
import { type Alert, AlertItem } from "./AlertItem";
import { LoadError } from "./LoadError";
import { ALL_RULES, identity } from "./rule-paths";

const MAX_ALERTS = 500;
/** Alerts that arrive together are shown together, so that many of them do not block the page. */
const REFRESH_MS = 200;

/** The same alert can come twice, from a worker that restarted or from two instances of the API,
 * always with its `match_id`. */
const keyOf = (a: Alert) => a.match_id;
/** Instances can send the alerts of different partitions in a different order. */
const timeOf = (a: Alert) => {
  const time = Number(String(a.ts_ms));
  return Number.isFinite(time) ? time : 0;
};

/** Newest first by `ts_ms` (those of the same time in the order of arrival), without repetitions,
 * at most `MAX_ALERTS` of each severity: many of one do not push out the few of another. */
function merge(fresh: Alert[], old: Alert[]): Alert[] {
  const seen = new Set<string>();
  const counts = new Map<string, number>();
  return [...fresh, ...old].sort((a, b) => timeOf(b) - timeOf(a)).filter((a) => {
    const count = counts.get(a.severity) ?? 0;
    if (count >= MAX_ALERTS || seen.has(keyOf(a))) return false;
    seen.add(keyOf(a));
    counts.set(a.severity, count + 1);
    return true;
  });
}

interface Lists {
  alerts: Alert[];
  /** Those that came during a pause. */
  waiting: Alert[];
  /** New alerts that were older than all those kept of their severity, so not kept: told. */
  cut: number;
}

/** `fresh` into the list `into`; a new alert that does not stay is counted in `cut`. */
function add(lists: Lists, into: "alerts" | "waiting", fresh: Alert[]): Lists {
  const known = new Set([...lists.alerts, ...lists.waiting].map(keyOf));
  const next = merge(fresh, lists[into]);
  const kept = new Set(next.map(keyOf));
  const cut = new Set(fresh.map(keyOf).filter((key) => !known.has(key) && !kept.has(key))).size;
  return { ...lists, [into]: next, cut: lists.cut + cut };
}

type Connection = StreamState | "connecting";
const TONES: Record<Connection, Tone> = {
  connecting: "neutral",
  open: "success",
  retrying: "warning",
  denied: "warning",
};

/** Recent alerts, and then the live ones. */
function useAlerts(ruleId: string | null, paused: boolean) {
  const query = ruleId === null ? "" : `&rule_id=${encodeURIComponent(ruleId)}`;
  const [start, setStart] = useState<Schema<"AlertsOut"> | null>(null);
  // Once: after that the stream continues by itself, also with another token.
  const load = useLoad<Schema<"AlertsOut">>(start ? null : `/v2/alerts?limit=${MAX_ALERTS}${query}`);
  // together, so that none gets lost between the two lists
  const [{ alerts, waiting, cut }, setLists] = useState<Lists>({ alerts: [], waiting: [], cut: 0 });
  const [connection, setConnection] = useState<Connection>("connecting");
  const [gap, setGap] = useState(false);

  if (load.data && !start) {
    setStart(load.data);
    // oldest first in the answer: those of the same time stay in that order, newest first
    setLists({ alerts: merge(((load.data.alerts ?? []) as unknown as Alert[]).toReversed(), []), waiting: [], cut: 0 });
  }

  const stopped = useRef(paused);
  useEffect(() => {
    stopped.current = paused;
    if (paused) return;
    setLists((old) =>
      old.waiting.length > 0 ? { ...add({ ...old, waiting: [] }, "alerts", old.waiting), waiting: [] } : old,
    );
  }, [paused]);

  useEffect(() => {
    if (!start) return;
    let fresh: Alert[] = []; // in the order of arrival
    let timer: ReturnType<typeof setTimeout> | undefined;
    const show = () => {
      timer = undefined;
      const batch = fresh.reverse();
      fresh = [];
      const list = stopped.current ? "waiting" : "alerts";
      setLists((old) => add(old, list, batch));
    };
    const stop = streamAlerts<Alert>({
      after: start.latest_cursor,
      ...(ruleId === null ? {} : { ruleId }),
      onAlert(alert) {
        fresh.push(alert);
        timer ??= setTimeout(show, REFRESH_MS);
      },
      onState: setConnection,
      onGap: () => setGap(true),
    });
    return () => {
      stop();
      clearTimeout(timer);
    };
  }, [start, ruleId]);

  /** The server may keep alerts from before those of the first answer. */
  const older = (start?.alerts?.length ?? 0) >= MAX_ALERTS;
  // a repeat of an alert that is shown already is not new
  const shownKeys = useMemo(() => new Set(alerts.map(keyOf)), [alerts]);
  const news = waiting.filter((a) => !shownKeys.has(keyOf(a))).length;
  return { ready: start !== null, older, load, alerts, waiting: news, cut, connection, gap };
}

function Feed({
  ruleId,
  severity,
  paused,
  noRules,
  onPause,
  onClear,
}: {
  ruleId: string | null;
  severity: Severity | null;
  paused: boolean;
  noRules: boolean;
  onPause(paused: boolean): void;
  onClear(): void;
}) {
  const t = useT();
  const { ready, older, load, alerts, waiting, cut, connection, gap } = useAlerts(ruleId, paused);
  const shown = useMemo(
    () => (severity === null ? alerts : alerts.filter((a) => a.severity === severity)).slice(0, MAX_ALERTS),
    [alerts, severity],
  );
  if (!ready) {
    return load.error ? <LoadError error={load.error} retry={load.reload} /> : <Loading />;
  }
  const filtered = ruleId !== null || severity !== null;
  const firstRule = noRules && !filtered;
  return (
    <>
      <div className="toolbar">
        <div className="row" role="status">
          <Badge tone={TONES[connection]}>{t(`alerts.${connection}`)}</Badge>
          {paused && <Badge tone="info">{t("alerts.paused")}</Badge>}
          <span className="muted">
            {shown.length === alerts.length
              ? t("alerts.shown", { n: alerts.length })
              : t("alerts.shownOf", { n: shown.length, total: alerts.length })}
          </span>
          {paused && waiting > 0 && <strong>{t("alerts.waiting", { n: waiting })}</strong>}
        </div>
        <Button icon={paused ? "play" : "pause"} onClick={() => onPause(!paused)}>
          {t(paused ? "alerts.resume" : "alerts.pause")}
        </Button>
      </div>
      {gap && <Notice tone="warning">{t("alerts.gap")}</Notice>}
      {shown.length > 0 ? (
        <ol className="list plain alerts" aria-label={t("alerts.list")}>
          {shown.map((alert) => (
            <AlertItem key={keyOf(alert)} alert={alert} link />
          ))}
        </ol>
      ) : filtered ? (
        <EmptyState
          icon="search"
          title={t("alerts.filtered")}
          actions={<Button onClick={onClear}>{t("alerts.clear")}</Button>}
        />
      ) : (
        <EmptyState
          icon="alerts"
          title={t(firstRule ? "alerts.noRules" : "alerts.empty")}
          actions={
            <ButtonLink
              variant="primary"
              icon={firstRule ? "plus" : "test"}
              href={href({ name: firstRule ? "rule-new" : "test" })}
            >
              {t(firstRule ? "rules.empty.action" : "alerts.empty.action")}
            </ButtonLink>
          }
        >
          {t(firstRule ? "alerts.noRules.text" : "alerts.empty.text")}
        </EmptyState>
      )}
      {shown.length >= MAX_ALERTS && <p className="muted small">{t("alerts.kept", { max: MAX_ALERTS })}</p>}
      {cut > 0 && <p className="muted small">{t("alerts.cut", { n: cut })}</p>}
      {severity !== null && older && shown.length < MAX_ALERTS && (
        <p className="muted small">{t("alerts.older", { max: MAX_ALERTS })}</p>
      )}
    </>
  );
}

export function Alerts() {
  const t = useT();
  const rules = useLoad<Schema<"RuleListOut">>(ALL_RULES);
  const [ruleId, setRuleId] = useState<string | null>(null);
  const [severity, setSeverity] = useState<Severity | null>(null);
  const [paused, setPaused] = useState(false);
  const options = (rules.data?.rules ?? []).map(identity).filter(({ id }) => id !== "");
  return (
    <>
      <PageHeader title={t("nav.alerts")} intro={t("alerts.intro")} />
      <div className="stack">
        <div className="filters">
          <Field label={t("alerts.rule")}>
            {(control) => (
              <select {...control} value={ruleId ?? ""} onChange={(e) => setRuleId(e.target.value || null)}>
                <option value="">{t("alerts.rule.all")}</option>
                {options.map(({ id, name }) => (
                  <option key={id} value={id}>
                    {name}
                  </option>
                ))}
              </select>
            )}
          </Field>
          <Field label={t("alerts.severity")}>
            {(control) => (
              <select
                {...control}
                value={severity ?? ""}
                onChange={(e) => setSeverity((e.target.value || null) as Severity | null)}
              >
                <option value="">{t("alerts.severity.all")}</option>
                {SEVERITIES.toReversed().map((s) => (
                  <option key={s} value={s}>
                    {t(`severity.${s}` satisfies MessageKey)}
                  </option>
                ))}
              </select>
            )}
          </Field>
        </div>
        <Feed
          key={ruleId ?? ""}
          ruleId={ruleId}
          severity={severity}
          paused={paused}
          noRules={rules.data?.rules?.length === 0}
          onPause={setPaused}
          onClear={() => {
            setRuleId(null);
            setSeverity(null);
          }}
        />
      </div>
    </>
  );
}
