import type { Schema } from "../api/client";
import { useLoad } from "../api/useLoad";
import { errorText, setLang, useLang, useT, type Lang, type MessageKey } from "../i18n";
import { connectionState } from "../state/connection";
import { session, useSession, type Session } from "../state/session";
import { setTheme, useTheme, type Theme } from "../state/theme";
import { Badge, Button, Card, Loading, Notice, PageHeader, Segmented } from "../ui";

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

function Server() {
  const t = useT();
  const health = useLoad<Schema<"HealthOut">>("/v2/health");
  return (
    <Card title={t("settings.server")}>
      {health.error && <Notice tone="danger">{errorText(t, health.error)}</Notice>}
      {health.data ? (
        <dl className="facts">
          <dt>{t("settings.server.status")}</dt>
          <dd>{health.data.status}</dd>
          <dt>{t("settings.server.version")}</dt>
          <dd>{health.data.version}</dd>
        </dl>
      ) : (
        health.loading && <Loading />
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
        <Connection />
        <Appearance />
        <Server />
      </div>
    </>
  );
}
