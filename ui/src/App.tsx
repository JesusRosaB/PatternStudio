import { useEffect, useRef, type ReactNode } from "react";
import { api, probe } from "./api/client";
import { setLang, useLang, useT, type T } from "./i18n";
import { Alerts } from "./pages/Alerts";
import { Editor } from "./pages/Editor";
import { Rules } from "./pages/Rules";
import { Settings } from "./pages/Settings";
import { Test } from "./pages/Test";
import { connectionState } from "./state/connection";
import { href, useRoute, type Route } from "./state/route";
import { session, useSession } from "./state/session";
import { TokenDialog } from "./TokenDialog";
import { Badge, Button, Icon, Notice } from "./ui";

const NAV = ["rules", "test", "alerts", "settings"] as const;
const CHECK_MS = 10_000;

function title(t: T, route: Route): string {
  switch (route.name) {
    case "rule-new":
      return t("page.rule-new");
    case "rule":
      return t("page.rule", { id: route.id });
    default:
      return t(`nav.${route.name}`);
  }
}

function Page({ route }: { route: Route }): ReactNode {
  switch (route.name) {
    case "rules":
      return <Rules />;
    case "rule-new":
      return <Editor />;
    case "rule":
      return <Editor ruleId={route.id} />;
    case "test":
      return <Test />;
    case "alerts":
      return <Alerts />;
    case "settings":
      return <Settings />;
  }
}

// the session keeps what the answer means
const checkHealth = () => api.get("/v2/health").catch(() => {});

export function App() {
  const t = useT();
  const lang = useLang();
  const route = useRoute();
  const current = useSession();
  const { online, access, prompt, version, stale } = current;
  const main = useRef<HTMLElement>(null);
  const heading = title(t, route);
  const page = href(route);

  useEffect(() => {
    document.documentElement.lang = lang;
    document.title = `${heading} · PatternStudio`;
  }, [lang, heading]);

  // a new page starts at its top, also for the keyboard and for screen readers
  const shown = useRef(page);
  useEffect(() => {
    if (shown.current === page) return;
    shown.current = page;
    // the first save of a rule changes the address and not the page: the user goes on where they are
    const focused = document.activeElement;
    if (focused !== main.current && main.current?.contains(focused)) return;
    window.scrollTo(0, 0);
    main.current?.focus({ preventScroll: true });
  }, [page]);

  // the button that opened the token dialog can be gone when it closes
  useEffect(() => {
    if (!prompt) return;
    return () => {
      if (document.activeElement === document.body) main.current?.focus();
    };
  }, [prompt]);

  useEffect(() => {
    if (online && session.get().access !== "granted") void probe();
  }, [online, version]);

  useEffect(() => {
    if (online && access !== "failed") return;
    const check = online ? probe : checkHealth;
    const timer = setInterval(() => void check(), CHECK_MS);
    return () => clearInterval(timer);
  }, [online, access]);

  const connection = connectionState(current);
  return (
    <div className="shell">
      <button type="button" className="skip" onClick={() => main.current?.focus()}>
        {t("app.skip")}
      </button>
      <aside className="sidebar" aria-label={t("app.sidebar")}>
        <a className="brand" href="#/rules" aria-label="PatternStudio">
          <img src="/ui/logo.svg" alt="" width="34" height="34" />
          <span>PatternStudio</span>
        </a>
        <nav aria-label={t("app.nav")}>
          {NAV.map((name) => (
            <a
              key={name}
              href={href({ name })}
              aria-current={
                route.name === name
                  ? "page"
                  : name === "rules" && route.name.startsWith("rule")
                    ? "true"
                    : undefined
              }
            >
              <Icon name={name} />
              <span>{t(`nav.${name}`)}</span>
            </a>
          ))}
        </nav>
        <div className="sidebar-foot">
          <div role="status">
            <Badge tone={connection.tone}>{t(connection.key)}</Badge>
          </div>
          <Button
            variant="ghost"
            lang={lang === "en" ? "es" : "en"}
            onClick={() => setLang(lang === "en" ? "es" : "en")}
          >
            {lang === "en" ? "Español" : "English"}
          </Button>
        </div>
      </aside>
      <main ref={main} tabIndex={-1}>
        {!online ? (
          <Notice
            tone="danger"
            icon="offline"
            actions={
              <Button onClick={() => void checkHealth()}>{t("action.retry")}</Button>
            }
          >
            {t("banner.offline")}
          </Notice>
        ) : (
          access === "denied" &&
          !prompt && (
            <Notice
              tone="warning"
              icon="key"
              actions={<Button onClick={session.openPrompt}>{t("action.enterToken")}</Button>}
            >
              {t("banner.denied")}
            </Notice>
          )
        )}
        {online && stale !== null && (
          <Notice tone="warning">{t("banner.stale", { s: stale })}</Notice>
        )}
        <Page route={route} />
      </main>
      {prompt && <TokenDialog />}
    </div>
  );
}
