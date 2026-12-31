import { Fragment } from "react";
import type { Schema } from "../api/client";
import { useLoad } from "../api/useLoad";
import { formatNumber, setLang, useLang, useT, type Lang, type MessageKey } from "../i18n";
import { connectionState } from "../state/connection";
import { session, useSession, type Session } from "../state/session";
import { setTheme, useTheme, type Theme } from "../state/theme";
import { Badge, Button, Card, Loading, PageHeader, Segmented } from "../ui";
import { LoadError } from "./LoadError";
import { Streams } from "./Streams";
import { Webhooks } from "./Webhooks";

const LANGUAGES: readonly { value: Lang; label: string; lang: string }[] = [
  { value: "en", label: "English", lang: "en" },
  { value: "es", label: "Español", lang: "es" },
];
const THEMES: readonly Theme[] = ["system", "light", "dark"];

function explanation({ online, access, token }: Session): MessageKey {
  if (!online) return "settings.connection.offline";
  if (access === "denied") return "settings.connection.denied";
  if (access === "failed") return "settings.connection.failed";
  if (access === "unknown") return "settings.connection.unknown";
  return token === null ? "settings.connection.open" : "settings.connection.token";
}

function Connection() {
  const t = useT();
  const current = useSession();
  const state = connectionState(current);
  const hasToken = current.token !== null;
  return (
    <Card title={t("settings.connection")}>
      <p className="row">
        <Badge tone={state.tone}>{t(state.key)}</Badge>
        {t(explanation(current))}
      </p>
      {current.access === "granted" && current.scopes !== null && (
        <p>{t("settings.scopes", { scopes: current.scopes.join(", ") })}</p>
      )}
      <div className="row">
        <Button icon="key" onClick={session.openPrompt}>
          {t(hasToken ? "action.changeToken" : "action.enterToken")}
        </Button>
        {hasToken && (
          <Button variant="ghost" onClick={session.forget}>
            {t("action.forgetToken")}
          </Button>
        )}
      </div>
    </Card>
  );
}

function Appearance() {
  const t = useT();
  const theme = useTheme();
  return (
    <Card title={t("settings.appearance")}>
      <div className="row wide">
        <Segmented
          label={t("settings.language")}
          value={useLang()}
          options={LANGUAGES}
          onChange={setLang}
        />
        <Segmented
          label={t("settings.theme")}
          value={theme}
          options={THEMES.map((value) => ({ value, label: t(`settings.theme.${value}`) }))}
          onChange={setTheme}
        />
      </div>
    </Card>
  );
}

/** 1048576 is "1 MB". */
function bytes(lang: Lang, n: number): string {
  const [size, unit] = n >= 1024 ** 2 ? [n / 1024 ** 2, "MB"] : [n / 1024, "KB"];
  return `${formatNumber(lang, Math.round(size * 10) / 10)} ${unit}`;
}

function Server() {
  const t = useT();
  const lang = useLang();
  const { data, error, loading, reload } = useLoad<Schema<"HealthOut">>("/v2/health");
  const limits: Partial<Schema<"HealthOut">["limits"]> = data?.limits ?? {};
  const facts: [MessageKey, string | undefined][] = [
    ["settings.server.batch", limits.max_ingest_batch && formatNumber(lang, limits.max_ingest_batch)],
    ["settings.server.dryrun", limits.max_dryrun_events && formatNumber(lang, limits.max_dryrun_events)],
    ["settings.server.event", limits.max_event_bytes && bytes(lang, limits.max_event_bytes)],
    ["settings.server.body", limits.max_body_bytes && bytes(lang, limits.max_body_bytes)],
  ].map(([key, value]) => [key as MessageKey, value ? String(value) : undefined]);
  return (
    <Card
      title={t("settings.server")}
      actions={
        <Button variant="ghost" busy={loading} onClick={reload}>
          {t("settings.server.refresh")}
        </Button>
      }
    >
      <LoadError error={error} retry={reload} />
      {!data && loading && <Loading />}
      {data && !error && (
        <dl className="facts">
          <dt>{t("settings.server.status")}</dt>
          <dd>
            {data.status === "ok" ? <Badge tone="success">{t("settings.server.ok")}</Badge> : data.status}
          </dd>
          <dt>{t("settings.server.version")}</dt>
          <dd>{data.version}</dd>
          {facts.map(
            ([key, value]) =>
              value !== undefined && (
                <Fragment key={key}>
                  <dt>{t(key)}</dt>
                  <dd>{value}</dd>
                </Fragment>
              ),
          )}
        </dl>
      )}
    </Card>
  );
}

export function Settings() {
  const t = useT();
  return (
    <>
      <PageHeader title={t("settings.title")} intro={t("settings.intro")} />
      <div className="stack">
        <div className="settings-grid">
          <Connection />
          <Appearance />
        </div>
        <Server />
        <Streams />
        <Webhooks />
      </div>
    </>
  );
}
