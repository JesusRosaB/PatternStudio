import { memo, useState } from "react";
import { isNumeric, toJson } from "../api/json";
import { formatTime, type MessageKey, type T, useLang, useT } from "../i18n";
import { en } from "../i18n/en";
import { describeValue, duration } from "../rule/describe";
import { isObject, type Json, SEVERITIES, type Severity } from "../rule/model";
import { href } from "../state/route";
import { Badge } from "../ui";
import { severityTone } from "./severity";

/** An alert as `match_to_dict` writes it. The server leaves out most of one that is too large. */
export interface Alert {
  match_id: string;
  rule_id: string;
  rule_name: string;
  severity: string;
  ts_ms: unknown;
  /** Of one server only; with a config topic there is none, and `match_id` tells alerts apart. */
  seq?: unknown;
  /** Where the stream goes on after it, in the answer of `GET /v2/alerts`. */
  cursor?: unknown;
  partition_key?: unknown[];
  events?: Record<string, unknown[]>;
  event_ts?: Record<string, unknown[]>;
  event_ids?: unknown[];
  details?: Record<string, unknown>;
  truncated?: boolean;
}

const MAX_EVENTS = 20; // of one step; the JSON has all of them

const text = (value: unknown): string => (typeof value === "string" ? value : toJson(value));

export const isSeverity = (value: unknown): value is Severity => (SEVERITIES as readonly unknown[]).includes(value);

/** 88.33333333333333 reads better as 88.333333. What is before the point stays as it is. */
function short(value: unknown): string {
  if (!isNumeric(value)) return text(value);
  const [, whole, fraction] = /^(-?\d+)(?:\.(\d+))?$/.exec(String(value)) ?? [];
  if (whole === undefined) return String(value); // 1e+22
  if (fraction === undefined || /^0+$/.test(fraction)) return whole;
  const digits = Math.min(15, Math.max(8, whole.replace("-", "").length + 6));
  return String(Number(Number(String(value)).toPrecision(digits)));
}

function aliasTitle(t: T, alias: string): string | null {
  if (alias === "_") return null;
  const step = /^step_(\d+)$/.exec(alias)?.[1];
  return step === undefined ? alias : t("alert.step", { n: Number(step) + 1 });
}

function Facts({ details }: { details: Record<string, unknown> }) {
  const t = useT();
  const lines: string[] = [];
  const { agg, value, count, absent, duration_ms } = details;
  if (typeof agg === "string") {
    const key = `agg.${agg}`;
    const name = Object.hasOwn(en, key) ? t(key as MessageKey) : agg;
    lines.push(t("alert.measure", { agg: name, value: short(value), count: text(count) }));
  }
  if (absent === true) lines.push(t("alert.absent"));
  else if (isNumeric(duration_ms)) lines.push(t("alert.took", { time: duration(duration_ms) }));
  return lines.map((line) => <p key={line}>{line}</p>);
}

function EventFields({ event }: { event: unknown }) {
  const t = useT();
  if (!isObject(event)) return <code>{text(event)}</code>;
  // the time is above the fields
  const fields = Object.entries(event).filter(([name]) => name !== "timestamp");
  if (fields.length === 0) return <p className="muted small">{t("alert.noFields")}</p>;
  return (
    <dl className="event-fields">
      {fields.map(([name, value]) => (
        <div key={name}>
          <dt>{name}</dt>
          <dd>{text(value)}</dd>
        </div>
      ))}
    </dl>
  );
}

function Body({ alert }: { alert: Alert }) {
  const t = useT();
  const lang = useLang();
  const [json, setJson] = useState(false);
  const { events, event_ts = {}, event_ids = [], details } = alert;
  // The ids follow the order of `event_ts`, which JavaScript changes for names such as "1".
  const known = !Object.keys(event_ts).some((alias) => /^\d+$/.test(alias));
  const starts = new Map<string, number>();
  let total = 0;
  for (const [alias, times] of Object.entries(event_ts)) {
    starts.set(alias, total);
    total += times.length;
  }
  /** The position of an event in a dry run, from 1 */
  const numberOf = (alias: string, i: number) => {
    const id = known ? event_ids[(starts.get(alias) ?? 0) + i] : undefined;
    const position = typeof id === "string" ? /^dry-run:0:(\d+)$/.exec(id)?.[1] : undefined;
    return position === undefined ? null : Number(position) + 1;
  };
  return (
    <div className="stack alert-body">
      {details && <Facts details={details} />}
      {!events && <p>{t("alert.noEvents")}</p>}
      {Object.entries(events ?? {}).map(([alias, list]) => (
        <div className="alert-step" key={alias}>
          {aliasTitle(t, alias) && <h3>{aliasTitle(t, alias)}</h3>}
          <ol className="plain alert-events">
            {list.slice(0, MAX_EVENTS).map((event, i) => {
              const n = numberOf(alias, i);
              const time = event_ts[alias]?.[i];
              return (
                <li key={i}>
                  <p className="row tight muted small">
                    {n !== null && <strong>{t("alert.event", { n })}</strong>}
                    {time !== undefined && <span>{formatTime(lang, time)}</span>}
                  </p>
                  <EventFields event={event} />
                </li>
              );
            })}
          </ol>
          {list.length > MAX_EVENTS && (
            <p className="muted small">{t("alert.moreEvents", { n: list.length - MAX_EVENTS })}</p>
          )}
        </div>
      ))}
      <details onToggle={(e) => setJson(e.currentTarget.open)}>
        <summary>{t("alert.json")}</summary>
        {json && <pre className="code-box">{toJson(alert, 2)}</pre>}
      </details>
    </div>
  );
}

/** An alert in one line, which opens to show its events. */
export const AlertItem = memo(function AlertItem({
  alert,
  start = false,
  link = false,
}: {
  alert: Alert;
  /** Open from the start */
  start?: boolean;
  /** Offer to open the rule */
  link?: boolean;
}) {
  const t = useT();
  const lang = useLang();
  const [open, setOpen] = useState(start);
  const { severity } = alert;
  // null: the event has no such field
  const key = (alert.partition_key ?? []).filter((v) => v !== null);
  return (
    <li>
      <details open={start} onToggle={(e) => e.target === e.currentTarget && setOpen(e.currentTarget.open)}>
        <summary>
          <time>{formatTime(lang, alert.ts_ms)}</time>
          <Badge tone={isSeverity(severity) ? severityTone[severity] : "neutral"}>
            {isSeverity(severity) ? t(`severity.${severity}`) : severity}
          </Badge>
          <strong>{alert.rule_name || alert.rule_id}</strong>
          {key.length > 0 && (
            <span className="muted alert-key">
              {t("alert.for", { key: key.map((v) => (typeof v === "string" ? v : describeValue(v as Json))).join(", ") })}
            </span>
          )}
        </summary>
        {open && (
          <>
            <Body alert={alert} />
            {link && <a href={href({ name: "rule", id: alert.rule_id })}>{t("alert.openRule")}</a>}
          </>
        )}
      </details>
    </li>
  );
});
