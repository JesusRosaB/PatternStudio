import { useEffect, useRef, useState } from "react";
import { api, ApiError, type Schema, toJson } from "../api/client";
import { formatTime, type T, useLang, useT } from "../i18n";
import { describePattern } from "../rule/describe";
import { readRule } from "../rule/model";
import { Badge, Button, Dialog, Loading, Notice } from "../ui";
import { forgetCopy, isSavedAnyway, pathOf, ruleError, type Stored } from "./rule-paths";

type Version = Schema<"VersionOut">;

/** The server writes its notes in English. */
function noteText(t: T, note: string): string {
  const version = /^restore of version (\d+)$/.exec(note)?.[1];
  return version ? t("history.restoreOf", { version }) : note;
}

function VersionItem({
  item,
  current,
  busy,
  onRestore,
}: {
  item: Version;
  current: boolean;
  busy: boolean;
  onRestore(): void;
}) {
  const t = useT();
  const lang = useLang();
  const [open, setOpen] = useState(false);
  const rule = readRule(item.rule);
  return (
    <li>
      <div className="list-main">
        <p className="row tight">
          <strong>{t("history.version", { version: item.version })}</strong>
          {current && <Badge tone="success">{t("history.current")}</Badge>}
          <span className="muted small">{formatTime(lang, item.created_at_ms)}</span>
        </p>
        {rule && (
          <p>
            {rule.name}: <span className="muted">{describePattern(t, rule.pattern)}</span>
          </p>
        )}
        {item.note && <p className="muted small">{noteText(t, item.note)}</p>}
        {item.invalid !== null && <p className="field-error">{t("history.invalid", { reason: item.invalid })}</p>}
        <details onToggle={(e) => setOpen(e.currentTarget.open)}>
          <summary>{t("history.json")}</summary>
          {open && <pre className="code-box">{toJson(item.rule, 2)}</pre>}
        </details>
      </div>
      {!current && item.invalid === null && (
        <Button
          icon="undo"
          busy={busy}
          aria-label={t("history.restoreLabel", { version: item.version })}
          onClick={onRestore}
        >
          {t("history.restore")}
        </Button>
      )}
    </li>
  );
}

/** The versions of a rule that the server keeps, and a way back to each one. */
export function History({
  id,
  name,
  onChange,
  onClose,
}: {
  id: string;
  name: string;
  onChange(stored: Stored): void;
  onClose(): void;
}) {
  const t = useT();
  const [versions, setVersions] = useState<Version[]>([]);
  const [next, setNext] = useState<number | null>(null);
  const [state, setState] = useState<"loading" | "ready">("loading");
  const [restoring, setRestoring] = useState<number | null>(null);
  const [error, setError] = useState<{ error: ApiError; retry(): void } | null>(null);
  const [done, setDone] = useState<string | null>(null);
  const abort = useRef<AbortController>(null);

  async function load(before: number | null) {
    abort.current?.abort();
    const { signal } = (abort.current = new AbortController());
    setState("loading");
    setError(null);
    try {
      const page = await api.get<Schema<"VersionListOut">>(
        `${pathOf(id)}/versions?limit=20${before === null ? "" : `&before=${before}`}`,
        { signal },
      );
      if (signal.aborted) return;
      setVersions((old) => (before === null ? page.versions : [...old, ...page.versions]));
      setNext(page.next_before);
    } catch (cause) {
      if (signal.aborted) return;
      setError({ error: cause as ApiError, retry: () => void load(before) });
    }
    setState("ready");
  }

  useEffect(() => {
    void load(null);
    return () => abort.current?.abort();
  }, [id]);

  async function restore(version: number) {
    setRestoring(version);
    setError(null);
    setDone(null);
    const accept = (stored: Stored) => {
      const same = stored.version === versions[0]?.version;
      setDone(
        same
          ? t("history.same", { from: version })
          : t("history.restored", { from: version, version: stored.version }),
      );
      forgetCopy(id);
      onChange(stored);
    };
    try {
      accept(await api.post<Stored>(`${pathOf(id)}/versions/${version}/restore`));
      await load(null);
    } catch (cause) {
      const failed = cause as ApiError;
      if (isSavedAnyway(failed)) {
        const stored = await api.get<Stored>(pathOf(id)).catch(() => null);
        if (stored) accept(stored);
        await load(null);
      }
      setError({ error: failed, retry: () => void restore(version) });
    } finally {
      setRestoring(null);
    }
  }

  return (
    <Dialog title={t("history.title", { name })} onClose={onClose} wide>
      <div className="stack">
        <p className="muted">{t("history.intro")}</p>
        {done && <Notice tone="success">{done}</Notice>}
        {error && (
          <Notice tone="danger" actions={<Button onClick={error.retry}>{t("action.retry")}</Button>}>
            {ruleError(t, error.error)}
          </Notice>
        )}
        <ol className="list plain" aria-busy={state === "loading"}>
          {versions.map((item, i) => (
            <VersionItem
              key={item.version}
              item={item}
              current={i === 0}
              busy={restoring === item.version}
              onRestore={() => restoring === null && void restore(item.version)}
            />
          ))}
        </ol>
        {state === "loading" && <Loading />}
        <div className="row end">
          {next !== null && state === "ready" && (
            <Button variant="ghost" onClick={() => void load(next)}>
              {t("history.more")}
            </Button>
          )}
          <Button onClick={onClose}>{t("action.close")}</Button>
        </div>
      </div>
    </Dialog>
  );
}
