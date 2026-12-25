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

const keyOf = (a: Alert) => `${String(a.seq)} ${a.match_id}`;

/** Newest first, without repetitions, at most `MAX_ALERTS`. */
function merge(fresh: Alert[], old: Alert[]): Alert[] {
  const seen = new Set<string>();
  return [...fresh, ...old]
    .filter((a) => !seen.has(keyOf(a)) && seen.add(keyOf(a)))
    .slice(0, MAX_ALERTS);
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
  const [alerts, setAlerts] = useState<Alert[]>([]);
  const [waiting, setWaiting] = useState<Alert[]>([]);
  const [connection, setConnection] = useState<Connection>("connecting");
  const [gap, setGap] = useState(false);

  if (load.data && !start) {
    setStart(load.data);
    setAlerts(((load.data.alerts ?? []) as unknown as Alert[]).toReversed());
  }

  const stopped = useRef(paused);
  useEffect(() => {
    stopped.current = paused;
    if (paused) return;
    setAlerts((old) => (waiting.length > 0 ? merge(waiting, old) : old));
    setWaiting([]);
  }, [paused]);

  useEffect(() => {
    if (!start) return;
    let fresh: Alert[] = []; // newest first
    let timer: ReturnType<typeof setTimeout> | undefined;
    const show = () => {
      timer = undefined;
      const batch = fresh;
      fresh = [];
      (stopped.current ? setWaiting : setAlerts)((old) => merge(batch, old));
    };
    const stop = streamAlerts<Alert>({
      after: Number(start.latest_seq ?? 0),
      ...(ruleId === null ? {} : { ruleId }),
      onAlert(alert) {
        fresh.unshift(alert);
        if (fresh.length > MAX_ALERTS) fresh.pop();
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

  return { ready: start !== null, load, alerts, waiting: waiting.length, connection, gap };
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
  const { ready, load, alerts, waiting, connection, gap } = useAlerts(ruleId, paused);
  const shown = useMemo(
    () => (severity === null ? alerts : alerts.filter((a) => a.severity === severity)),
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
      {alerts.length >= MAX_ALERTS && <p className="muted small">{t("alerts.kept", { max: MAX_ALERTS })}</p>}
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
