import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api, ApiError, type Schema } from "../api/client";
import { useLoad } from "../api/useLoad";
import { useT } from "../i18n";
import { describePattern } from "../rule/describe";
import { readRule, type Rule } from "../rule/model";
import { draft, isDirty } from "../state/draft";
import { href, navigate } from "../state/route";
import { useCan, useSession } from "../state/session";
import { trial } from "../state/trial";
import {
  Badge,
  Button,
  ButtonLink,
  ConfirmDialog,
  EmptyState,
  Icon,
  IconButton,
  Loading,
  Notice,
  PageHeader,
  TextField,
} from "../ui";
import { History } from "./History";
import { LoadError } from "./LoadError";
import { forgetCopy, identity, isSavedAnyway, pathOf, ruleError, type Stored } from "./rule-paths";
import { severityTone } from "./severity";

type Page = Schema<"RuleListOut">;
const PAGE = "/v2/rules?limit=100";

interface More {
  /** The first page that these belong to */
  of: Page | undefined;
  rules: Stored[];
  next: string | null;
  error: ApiError | null;
}

/** The rules page by page, with the changes made here. */
function useRules() {
  const first = useLoad<Page>(PAGE);
  const [more, setMore] = useState<More>({ of: undefined, rules: [], next: null, error: null });
  const [changes, setChanges] = useState<{ of: Page | undefined; byId: Map<string, Stored | null> }>({
    of: undefined,
    byId: new Map(),
  });
  const [loadingMore, setLoadingMore] = useState(false);
  const abort = useRef<AbortController>(null);

  const page = first.data;
  const rest = useMemo(
    () => (more.of === page ? more : { of: page, rules: [], next: page?.next_after ?? null, error: null }),
    [more, page],
  );
  useEffect(() => () => abort.current?.abort(), [page]);

  const loadMore = useCallback(async () => {
    if (rest.next === null) return;
    abort.current?.abort();
    const { signal } = (abort.current = new AbortController());
    setLoadingMore(true);
    try {
      const found = await api.get<Page>(`${PAGE}&after=${encodeURIComponent(rest.next)}`, { signal });
      if (!signal.aborted) {
        setMore({ of: page, rules: [...rest.rules, ...found.rules], next: found.next_after, error: null });
      }
    } catch (cause) {
      if (!signal.aborted) setMore({ ...rest, error: cause as ApiError });
    }
    if (abort.current?.signal === signal) setLoadingMore(false);
  }, [rest, page]);

  // an error that the session has got over since, as in `useLoad`
  const { online, access } = useSession();
  const { error } = rest;
  const over = (error?.code === "network" && online) || (error?.status === 401 && access === "granted");
  useEffect(() => {
    if (over) void loadMore();
  }, [over, error]);

  const rules = useMemo(() => {
    const own = changes.of === page ? changes.byId : new Map<string, Stored | null>();
    return [...(page?.rules ?? []), ...(rest.rules ?? [])].flatMap((stored) => {
      const changed = own.get(identity(stored).id);
      return changed === null ? [] : [changed ?? stored];
    });
  }, [page, rest, changes]);

  /** `null`: the rule is gone. */
  const change = (id: string, stored: Stored | null) =>
    setChanges((now) => ({ of: page, byId: new Map(now.of === page ? now.byId : []).set(id, stored) }));

  return { first, rules, next: rest.next, moreError: rest.error, loadingMore, loadMore, change };
}

const plain = (text: string) => text.normalize("NFD").replace(/\p{Mn}/gu, "").toLowerCase();

function contains({ rule }: Stored, query: string): boolean {
  const texts = [rule.name, rule.id, rule.description, ...(Array.isArray(rule.tags) ? rule.tags : [])];
  return texts.some((text) => typeof text === "string" && plain(text).includes(query));
}

function Row({
  stored,
  onChange,
  onHistory,
  onDelete,
}: {
  stored: Stored;
  onChange(stored: Stored): void;
  onHistory(): void;
  onDelete(): void;
}) {
  const t = useT();
  const { id, name } = identity(stored);
  const rule: Rule | null = readRule(stored.rule);
  const invalid = stored.invalid !== null;
  const active = stored.rule.enabled !== false;
  const write = useCan("write");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<ApiError | null>(null);

  async function setActive(next: boolean) {
    if (busy) return;
    setBusy(true);
    setError(null);
    const accept = (changed: Stored) => {
      forgetCopy(id);
      onChange(changed);
    };
    try {
      accept(await api.post<Stored>(`${pathOf(id)}/${next ? "enable" : "disable"}`));
    } catch (cause) {
      const failed = cause as ApiError;
      const now = isSavedAnyway(failed) ? await api.get<Stored>(pathOf(id)).catch(() => null) : null;
      if (now) accept(now);
      else setError(failed);
    }
    setBusy(false);
  }

  const kind = rule?.pattern.kind;
  return (
    <li>
      <span className={`block-icon ${kind ?? ""}`}>
        <Icon name={kind ?? "warning"} />
      </span>
      <div className="list-main">
        <p className="row tight">
          <a className="list-name" href={href({ name: "rule", id })}>
            {name}
          </a>
          {invalid && <Badge tone="danger">{t("rules.invalid")}</Badge>}
          {!invalid && rule && (
            <Badge tone={severityTone[rule.severity ?? "info"]}>{t(`severity.${rule.severity ?? "info"}`)}</Badge>
          )}
          {!invalid && stored.deploy_status === "failed" && (
            <Badge tone="warning">{t("rules.notDeployed")}</Badge>
          )}
          {!invalid && stored.deploy_status === "pending" && <Badge>{t("rules.pending")}</Badge>}
          {(rule?.tags ?? []).map((tag) => (
            <span className="tag" key={tag}>
              {tag}
            </span>
          ))}
        </p>
        {rule?.description && <p className="clip">{rule.description}</p>}
        {rule && <p className="muted small clip">{describePattern(t, rule.pattern)}</p>}
        {invalid && (
          <>
            <p>{t("rules.invalid.text")}</p>
            <p className="muted small">{t("rules.invalid.reason", { reason: stored.invalid ?? "" })}</p>
          </>
        )}
        {!invalid && stored.deploy_status === "failed" && (
          <p className="row tight">
            {t("rules.notDeployed.text")}
            {write && (
              <Button variant="ghost" busy={busy} onClick={() => void setActive(active)}>
                {t("rules.deployRetry")}
              </Button>
            )}
          </p>
        )}
        {error && <Notice tone="danger">{ruleError(t, error)}</Notice>}
      </div>
      <div className="list-actions">
        {write ? (
          <label className="switch">
            <input
              type="checkbox"
              role="switch"
              aria-label={t("rules.activeLabel", { name })}
              checked={active && !invalid}
              disabled={invalid}
              aria-busy={busy}
              onChange={(e) => void setActive(e.target.checked)}
            />
            <span aria-hidden="true">{t(active && !invalid ? "rules.active" : "rules.off")}</span>
          </label>
        ) : (
          <span className="muted small">{t(active && !invalid ? "rules.active" : "rules.off")}</span>
        )}
        <IconButton
          icon="test"
          label={t("rules.test", { name })}
          disabled={invalid}
          onClick={() => {
            trial.change({ ruleId: id });
            navigate({ name: "test" });
          }}
        />
        <IconButton icon="history" label={t("rules.history", { name })} onClick={onHistory} />
        {write && <IconButton icon="trash" label={t("rules.delete", { name })} onClick={onDelete} />}
      </div>
    </li>
  );
}

type Deleted = { id: string; name: string } & ({ state: "done" } | { state: "pending" | "failed"; error: ApiError });

export function Rules() {
  const t = useT();
  const write = useCan("write");
  const { first, rules, next, moreError, loadingMore, loadMore, change } = useRules();
  const [query, setQuery] = useState("");
  const [history, setHistory] = useState<{ id: string; name: string; version: number } | null>(null);
  const [asking, setAsking] = useState<{ id: string; name: string } | null>(null);
  const [deleted, setDeleted] = useState<Deleted[]>([]);
  const top = useRef<HTMLDivElement>(null);

  // a search has to know all rules
  const wanted = plain(query.trim());
  const complete = wanted !== "" && next !== null;
  useEffect(() => {
    if (complete && !loadingMore && !moreError) void loadMore();
  }, [complete, loadingMore, moreError, loadMore]);
  useEffect(() => {
    if (complete && moreError) void loadMore(); // other words, another try
  }, [wanted]);
  const shown = useMemo(() => (wanted === "" ? rules : rules.filter((r) => contains(r, wanted))), [rules, wanted]);

  async function remove({ id, name }: { id: string; name: string }) {
    setAsking(null);
    // what went well needs no more attention; the rest stays until it is solved
    const others = (list: Deleted[]) => list.filter((d) => d.id !== id && d.state !== "done");
    setDeleted(others);
    let result: Deleted = { id, name, state: "done" };
    try {
      await api.del(pathOf(id));
    } catch (cause) {
      const error = cause as ApiError;
      if (error.code === "deploy_failed") result = { id, name, state: "pending", error };
      else if (error.code !== "rule_not_found") result = { id, name, state: "failed", error };
    }
    if (result.state !== "failed") {
      change(id, null);
      const now = draft.get();
      if (now.base?.id === id) {
        if (isDirty(now)) draft.detach();
        else draft.clear();
      }
    }
    setDeleted((list) => [...others(list), result]);
    top.current?.focus(); // the button that had it is gone
  }

  const clear = (
    <Button variant="ghost" onClick={() => setQuery("")}>
      {t("rules.clear")}
    </Button>
  );
  const empty = first.data !== undefined && rules.length === 0 && next === null;
  return (
    <div ref={top} tabIndex={-1} className="page">
      <PageHeader
        title={t("nav.rules")}
        intro={t("rules.intro")}
        actions={
          first.data && !empty && write ? (
            <ButtonLink variant="primary" icon="plus" href={href({ name: "rule-new" })}>
              {t("rules.new")}
            </ButtonLink>
          ) : undefined
        }
      />
      <div className="stack">
        {deleted.map((item) =>
          item.state === "done" ? (
            <Notice key={item.id} tone="success">
              {t("rules.deleted", { name: item.name })}
            </Notice>
          ) : item.state === "pending" ? (
            <Notice
              key={item.id}
              tone="warning"
              actions={<Button onClick={() => void remove(item)}>{t("rules.deleteRetry")}</Button>}
            >
              {t("rules.deletedPending", { name: item.name })}
            </Notice>
          ) : (
            <Notice key={item.id} tone="danger">
              {t("rules.deleteFailed", { name: item.name, reason: ruleError(t, item.error) })}
            </Notice>
          ),
        )}
        <LoadError error={first.error} retry={first.reload} area="rules" />
        {!first.data && first.loading && <Loading />}
        {empty && (
          <EmptyState
            icon="rules"
            title={t("rules.empty")}
            actions={
              write && (
                <ButtonLink variant="primary" icon="plus" href={href({ name: "rule-new" })}>
                  {t("rules.empty.action")}
                </ButtonLink>
              )
            }
          >
            {t("rules.empty.text")}
          </EmptyState>
        )}
        {first.data && !empty && (
          <>
            <div className="toolbar">
              <TextField
                type="search"
                label={t("rules.search")}
                placeholder={t("rules.search.hint")}
                value={query}
                onChange={(e) => setQuery(e.target.value)}
              />
              <p className="muted" role="status">
                {t(next === null ? "rules.shown" : "rules.shownMore", { shown: shown.length, total: rules.length })}
              </p>
            </div>
            {shown.length > 0 && (
              <ul className="list" aria-label={t("rules.list")}>
                {shown.map((stored, i) => {
                  const who = identity(stored);
                  return (
                    <Row
                      key={who.id || i}
                      stored={stored}
                      onChange={(changed) => change(who.id, changed)}
                      onHistory={() => setHistory({ ...who, version: stored.version })}
                      onDelete={() => setAsking(who)}
                    />
                  );
                })}
              </ul>
            )}
            {shown.length === 0 && !complete && (
              <EmptyState icon="search" title={t("rules.none", { text: query.trim() })} actions={clear} />
            )}
            {loadingMore && <Loading />}
            <LoadError error={moreError} retry={() => void loadMore()} area="rules" />
            {next !== null && (!complete || moreError) && !loadingMore && (
              <div className="row">
                <Button onClick={() => void loadMore()}>{t("rules.more")}</Button>
              </div>
            )}
          </>
        )}
      </div>
      {history && (
        <History
          {...history}
          onChange={(stored) => {
            change(history.id, stored);
            setHistory({ ...history, version: stored.version });
          }}
          onClose={() => setHistory(null)}
        />
      )}
      {asking && (
        <ConfirmDialog
          title={t("delete.title", { name: asking.name })}
          confirm={t("delete.confirm")}
          onConfirm={() => void remove(asking)}
          onCancel={() => setAsking(null)}
        >
          <p>{t("delete.rule")}</p>
          {draft.get().base?.id === asking.id && isDirty(draft.get()) && <p>{t("delete.ruleDraft")}</p>}
        </ConfirmDialog>
      )}
    </div>
  );
}
