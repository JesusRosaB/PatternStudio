import { useEffect, useMemo, useReducer, useRef, useState } from "react";
import { api, ApiError, parseJson, type Schema } from "../api/client";
import { useLoad } from "../api/useLoad";
import { Blocks } from "../editor/Blocks";
import { EditingContext, type Editing, type Focus, type Undoable, undoText } from "../editor/context";
import { focusUnfinished } from "../editor/blocks/inputs";
import { Diagram } from "../editor/Diagram";
import { Explain } from "../editor/Explain";
import { JsonView, readText } from "../editor/JsonView";
import { toProblems, unfinished } from "../editor/problems";
import { Prompt } from "../editor/Prompt";
import { Start } from "../editor/Start";
import { useCheck } from "../editor/useCheck";
import { errorText, formatTime, useLang, useT } from "../i18n";
import { isObject, type Path, readRule, type Rule } from "../rule/model";
import { contentOf, type Draft, draft, isBlank, isDirty, newWork, type StoredRule, useDraft } from "../state/draft";
import { useCan } from "../state/session";
import { trial } from "../state/trial";
import { href, navigate, type Route, useLeaveGuard } from "../state/route";
import { Badge, Button, ButtonLink, Card, Dialog, EmptyState, Loading, Notice, PageHeader, Segmented } from "../ui";
import { RuleBounds } from "./RuleBounds";

const pathOf = (id: string) => `/v2/rules/${encodeURIComponent(id)}`;

/** Asks before the changes are thrown away. */
function LeaveDialog({
  title,
  name,
  onStay,
  onLeave,
}: {
  title: string;
  name: string;
  onStay(): void;
  onLeave(): void;
}) {
  const t = useT();
  const stay = useRef<HTMLButtonElement>(null);
  return (
    <Dialog title={title} onClose={onStay} initialFocus={stay}>
      <div className="stack">
        <p>{t("leave.text", { name })}</p>
        <div className="row end">
          <Button variant="danger" onClick={onLeave}>
            {t("leave.discard")}
          </Button>
          <Button ref={stay} onClick={onStay}>
            {t("leave.stay")}
          </Button>
        </div>
      </div>
    </Dialog>
  );
}

const nameOf = ({ rule, base }: Draft, fallback: string) => rule?.name.trim() || base?.id || fallback;

/** The page of a rule: a stored one, or a new one without `ruleId`. */
export function Editor({ ruleId }: { ruleId?: string }) {
  const t = useT();
  const now = useDraft();
  const mine = (now.base?.id ?? null) === (ruleId ?? null);
  const other = !mine && isDirty(now); // changes to another rule, which nobody has saved

  const load = useLoad<StoredRule>(ruleId === undefined || other ? null : pathOf(ruleId));
  // a rule that this release refuses can still be read from its history
  const refused = load.error?.code === "stored_rule_invalid";
  const history = useLoad<Schema<"VersionListOut">>(
    refused && ruleId !== undefined ? `${pathOf(ruleId)}/versions?limit=1` : null,
  );
  const stored = useMemo((): StoredRule | null => {
    const last = history.data?.versions?.[0];
    if (refused) return last ? { ...last, updated_at_ms: last.created_at_ms } : null;
    return isObject(load.data?.rule) ? load.data : null;
  }, [refused, load.data, history.data]);
  const newer = mine && stored !== null && now.base !== null && stored.updated_at_ms > now.base.updated;

  // a copy from an earlier visit can be old: it is not for editing before the server has answered
  const [found] = useState(now.base);
  const unsure =
    mine &&
    found !== null &&
    now.base === found &&
    !isDirty(now) &&
    (newer || (load.data === undefined && load.error === null));

  useEffect(() => {
    if (other) return;
    if (ruleId === undefined) {
      if (!mine) draft.clear();
    } else if (stored && (!mine || (newer && !isDirty(now)))) {
      draft.open(ruleId, stored);
    }
  }, [other, mine, ruleId, stored, newer, now]);

  const guard = useLeaveGuard((to: Route) => {
    const doc = draft.get();
    const same = to.name === "rule" ? to.id === doc.base?.id : to.name === "rule-new" && !doc.base;
    return to.name !== "test" && !same && isDirty(doc) && !other; // the Test page uses the draft
  });
  const dialog = guard.to && (
    <LeaveDialog
      title={t("leave.title")}
      name={nameOf(now, t("page.rule-new"))}
      onStay={guard.stay}
      onLeave={() => {
        draft.clear();
        guard.leave();
      }}
    />
  );

  const title = ruleId === undefined ? t("page.rule-new") : t("page.rule", { id: ruleId });
  if (other) {
    return (
      <>
        <PageHeader title={title} />
        <EmptyState
          icon="warning"
          title={t("other.title", { name: nameOf(now, t("page.rule-new")) })}
          actions={
            <>
              <ButtonLink
                variant="primary"
                href={href(now.base ? { name: "rule", id: now.base.id } : { name: "rule-new" })}
              >
                {t("other.continue")}
              </ButtonLink>
              <Button variant="danger" onClick={draft.clear}>
                {t("leave.discard")}
              </Button>
            </>
          }
        >
          {t("other.text")}
        </EmptyState>
      </>
    );
  }
  if (mine && !unsure) {
    return (
      <>
        <Workspace key={now.session} doc={now} newer={newer ? stored : null} />
        {dialog}
      </>
    );
  }
  const error =
    history.error ??
    (refused ? null : load.error) ??
    (load.data && !stored ? new ApiError(200, "bad_response", "") : null);
  return (
    <>
      <PageHeader title={title} />
      {error?.code === "rule_not_found" ? (
        <EmptyState
          icon="search"
          title={t("missing.title")}
          actions={<ButtonLink href={href({ name: "rules" })}>{t("missing.back")}</ButtonLink>}
        >
          {t("missing.text")}
        </EmptyState>
      ) : error ? (
        <Notice tone="danger" actions={<Button onClick={load.reload}>{t("action.retry")}</Button>}>
          {errorText(t, error)}
        </Notice>
      ) : (
        <Loading />
      )}
    </>
  );
}

type View = "blocks" | "diagram" | "json";
const VIEWS: readonly View[] = ["blocks", "diagram", "json"];

type Saved =
  | { kind: "saved" | "unchanged"; version: number; enabled: boolean }
  | { kind: "failed"; error: ApiError };

/** What a change puts in the draft; `work` only if it becomes another rule. */
type Content = Pick<Draft, "rule" | "text"> & { work?: number };

interface Snapshot extends Pick<Draft, "rule" | "text" | "work"> {
  what: Undoable;
  /** The list in which a choice was made, for `choose` */
  list?: string;
}

function SaveNotice({ saved, onSaveAsNew }: { saved: Saved; onSaveAsNew(): void }) {
  const t = useT();
  if (saved.kind !== "failed") {
    const runs = t(saved.enabled ? "save.runs" : "save.off");
    return (
      <Notice tone={saved.kind === "saved" ? "success" : "info"}>
        {t(`save.${saved.kind}`, { version: saved.version })} {runs}
      </Notice>
    );
  }
  const { error } = saved;
  const details = isObject(error.details) ? error.details : {};
  const fields = Array.isArray(details.event_key_fields) ? details.event_key_fields.join(", ") : "";
  return (
    <Notice
      tone={error.code === "deploy_failed" ? "warning" : "danger"}
      actions={
        error.code === "rule_not_found" && <Button onClick={onSaveAsNew}>{t("save.asNew")}</Button>
      }
    >
      <p>{error.code === "network" ? t("save.noAnswer") : errorText(t, error)}</p>
      {error.code === "partition_key_mismatch" && (
        <p>{fields ? t("save.keyFields", { fields }) : t("save.noKeyFields")}</p>
      )}
    </Notice>
  );
}

function Workspace({ doc, newer }: { doc: Draft; newer: StoredRule | null }) {
  const t = useT();
  const lang = useLang();
  const { base, rule, text } = doc;
  const write = useCan("write"); // without it the rule is only shown
  const [view, setView] = useState<View>("blocks");
  const [undo, setUndo] = useState<Snapshot | null>(null);
  const [saved, setSaved] = useState<Saved | null>(null);
  const [saving, setSaving] = useState(false);
  const [generating, setGenerating] = useState(false);
  const [missing, setMissing] = useState({ name: false, id: false });
  const [loadNewer, setLoadNewer] = useState(false);
  const [conflict, setConflict] = useState<StoredRule | null>(null); // what a save found in its way
  const [restarts, setRestarts] = useState(0);
  const [, redraw] = useReducer((n: number) => n + 1, 0);
  const root = useRef<HTMLDivElement>(null);
  const focus = useRef<Focus | null>(null);

  const theirs = conflict && (!newer || conflict.updated_at_ms >= newer.updated_at_ms) ? conflict : newer;

  const blank = isBlank(doc);
  const dirty = isDirty(doc);
  const broken = text !== null;
  const started = rule !== null || broken;

  // the text decides while it has an error: the server says what is wrong with it
  const read = useMemo(() => (text === null ? null : readText(t, text, base?.id)), [t, text, base?.id]);
  const check = useCheck(read ? read.value : rule, lang);
  const problems = useMemo(
    () => (check.result ? toProblems(t, read ? null : rule, check.result.errors as Record<string, string>[]) : []),
    [t, rule, read, check.result],
  );
  const toComplete = useMemo(
    () => [
      ...(rule && !read ? unfinished(t, rule) : []),
      ...(check.result?.warnings ?? []).map((message) => ({ message, place: "", block: null })),
    ],
    [t, rule, read, check.result],
  );
  const marked = useMemo(
    () => new Set(problems.flatMap(({ block, place }) => [block?.join(".") ?? "", place])),
    [problems],
  );
  const serverRule = useMemo(() => {
    const made = check.current && check.result?.valid ? readRule(check.result.rule) : null;
    return made && (!base || made.id === base.id) ? made : null;
  }, [check.current, check.result, base]);

  // the Test page goes on with this rule, also if another one was chosen there before
  useEffect(() => {
    if (!blank) trial.change({ ruleId: null });
  }, [blank]);

  // after an edit that moves, adds or removes blocks, the focus follows
  useEffect(() => {
    const wanted = focus.current;
    if (!wanted || !root.current) return;
    focus.current = null;
    const blocks = [...root.current.querySelectorAll<HTMLElement>("[data-path]")];
    for (let path = wanted.path; path.length > 0; path = path.slice(0, -1)) {
      const block = blocks.find((b) => b.dataset.path === path.join("."));
      if (!block) continue;
      const button = block.querySelector<HTMLButtonElement>(`[data-control="${wanted.control}"]`);
      (button && !button.disabled ? button : block).focus();
      return;
    }
  });

  // Undo goes back one step, and only over the change it names: any other edit ends it.
  function change(next: Content, before: Snapshot | null = null) {
    setSaved(null);
    setUndo(before);
    draft.change(next);
  }
  /** For a new rule, another id means that another rule takes its place. */
  const workOf = (next: Rule | null) => (base || next?.id === rule?.id ? doc.work : newWork());
  function replace(next: Content, what: Undoable) {
    change({ work: workOf(next.rule), ...next }, { rule, text, work: doc.work, what });
  }
  const editing: Editing | null = rule && {
    rule,
    stored: base !== null,
    problems: marked,
    edit(next, to) {
      focus.current = to ?? null;
      change({ rule: next, text: null });
    },
    replace(next, what, to) {
      if (next === rule) return;
      focus.current = to ?? null;
      replace({ rule: next, text: null }, what);
    },
    choose(list, make) {
      const from = undo?.list === list && undo.rule ? undo.rule : rule;
      const next = make(from);
      if (next === rule) return;
      const before = { rule: from, text: null, work: doc.work, what: "converted", list } as const;
      change({ rule: next, text: null }, next === from ? null : before);
    },
    openJson: () => setView("json"),
  };

  function open(path: Path) {
    focus.current = { path };
    setView("blocks");
    redraw(); // the focus moves after that, also if the blocks are already there
  }

  function restart() {
    draft.change({ sentence: "" });
    setRestarts((n) => n + 1);
    replace(base ? contentOf(parseJson(base.text)) : { rule: null, text: null }, "restarted");
  }

  /** `over`: the version on the server that the user wants to replace, instead of the one opened. */
  async function save(over?: StoredRule) {
    if (!rule || broken || saving || generating || focusUnfinished(root.current)) return;
    if (!base) {
      const lacks = { name: rule.name.trim() === "", id: rule.id === "" };
      setMissing(lacks);
      if (lacks.name || lacks.id) {
        setView("blocks");
        requestAnimationFrame(() =>
          root.current?.querySelector<HTMLElement>(`[data-field="${lacks.name ? "name" : "id"}"]`)?.focus(),
        );
        return;
      }
    }
    setSaving(true);
    setSaved(null);
    const id = base?.id ?? rule.id;
    const accept = (stored: StoredRule): boolean => {
      const unchanged = draft.get().rule === rule;
      if (!draft.saved(doc.work, rule, id, stored)) return false;
      setConflict(null);
      // what can be undone since then is of a rule that has its id now
      setUndo((last) => (unchanged || !last?.rule ? null : { ...last, rule: { ...last.rule, id } }));
      // also if the user has been on another page in between
      if (!base && window.location.hash === href({ name: "rule-new" })) navigate({ name: "rule", id });
      return true;
    };
    try {
      const stored = await (base
        ? api.put<Schema<"StoredRuleOut">>(
            `${pathOf(id)}?expected_version=${over?.version ?? base.version}` +
              `&expected_updated_at_ms=${over?.updated_at_ms ?? base.updated}`,
            rule,
          )
        : api.post<Schema<"StoredRuleOut">>("/v2/rules", rule));
      const { version } = stored;
      const kind = base?.version === version ? "unchanged" : "saved";
      if (accept(stored)) setSaved({ kind, version, enabled: rule.enabled ?? true });
    } catch (cause) {
      let error = cause instanceof ApiError ? cause : new ApiError(0, "unknown", String(cause));
      if (error.code === "version_conflict") {
        try {
          setConflict(await api.get<Schema<"StoredRuleOut">>(pathOf(id)));
          return;
        } catch (reason) {
          error = reason as ApiError;
        }
      }
      if (error.code === "deploy_failed") {
        // it is stored all the same
        const version = isObject(error.details) ? Number(error.details.version) : 1;
        const stored = await api
          .get<Schema<"StoredRuleOut">>(pathOf(id))
          .catch(() => ({ rule, version, updated_at_ms: base?.updated ?? 0 }));
        accept(stored);
      }
      setSaved({ kind: "failed", error });
    } finally {
      setSaving(false);
    }
  }

  const undoButton = undo && (
    <Button
      variant="ghost"
      icon="undo"
      disabled={saving}
      onClick={() => replace({ rule: undo.rule, text: undo.text, work: undo.work }, "undone")}
    >
      {t(undoText(undo.what))}
    </Button>
  );

  return (
    <div className="editor" ref={root}>
      <div className="editor-head">
        <PageHeader
          title={nameOf(doc, t("page.rule-new"))}
          intro={
            started ? (
              <span className="row tight">
                {base && <code>{base.id}</code>}
                {base && <span>{t("editor.version", { version: base.version })}</span>}
                {dirty && <Badge tone="warning">{t("editor.unsaved")}</Badge>}
              </span>
            ) : (
              t("editor.intro")
            )
          }
          actions={
            started && (
              <>
                <ButtonLink
                  icon="test"
                  href={href({ name: "test" })}
                  onClick={(e) => {
                    if (focusUnfinished(root.current)) e.preventDefault(); // as `save` does
                  }}
                >
                  {t("editor.test")}
                </ButtonLink>
                {write && (
                  <Button
                    variant="primary"
                    icon="check"
                    busy={saving}
                    disabled={broken || !rule || generating}
                    onClick={() => void save()}
                  >
                    {t((rule?.enabled ?? true) ? "editor.saveDeploy" : "editor.save")}
                  </Button>
                )}
              </>
            )
          }
        />
        {saved && (
          <SaveNotice
            saved={saved}
            onSaveAsNew={() => {
              setSaved(null);
              draft.detach();
              navigate({ name: "rule-new" });
            }}
          />
        )}
      </div>
      <div className="stack">
        {!write && <Notice icon="key">{t("editor.readOnly")}</Notice>}
        {base && <RuleBounds id={base.id} rule={rule} />}
        {theirs && base && (
          <Notice
            tone={conflict ? "danger" : "warning"}
            actions={
              <>
                <Button disabled={saving} onClick={() => setLoadNewer(true)}>
                  {t("editor.newer.load")}
                </Button>
                {conflict && (
                  <Button disabled={saving || broken || generating} onClick={() => void save(theirs)}>
                    {t("editor.newer.overwrite")}
                  </Button>
                )}
              </>
            }
          >
            {theirs.version === base.version
              ? t(conflict ? "editor.switched.notSaved" : "editor.switched", {
                  state: t(isObject(theirs.rule) && theirs.rule.enabled === false ? "editor.switched.off" : "editor.switched.on"),
                  time: formatTime(lang, theirs.updated_at_ms),
                })
              : t(conflict ? "editor.newer.notSaved" : "editor.newer", {
                  version: theirs.version,
                  time: formatTime(lang, theirs.updated_at_ms),
                })}
            {loadNewer && (
              <LeaveDialog
                title={t("editor.newer.title")}
                name={nameOf(doc, base.id)}
                onStay={() => setLoadNewer(false)}
                onLeave={() => draft.open(base.id, theirs)}
              />
            )}
          </Notice>
        )}
        {write && (
        <Prompt
          key={restarts}
          rule={blank ? null : rule}
          id={base?.id}
          text={doc.sentence}
          disabled={broken || saving}
          actions={
            <>
              {!started && undoButton}
              {started && dirty && (
                <Button variant="ghost" disabled={saving} onClick={restart}>
                  {t(base ? "editor.revert" : "editor.restart")}
                </Button>
              )}
            </>
          }
          onText={(sentence) => draft.change({ sentence })}
          onBusy={setGenerating}
          onRule={(made) => replace({ rule: made, text: null }, "generated")}
        />
        )}
        {!started ? (
          write && (
            <div inert={generating}>
              <Start onRule={(chosen) => replace({ rule: chosen, text: null }, "template")} />
            </div>
          )
        ) : (
          <div className={`editor-columns ${generating ? "waiting" : ""}`} inert={generating}>
            <div className="editor-main">
              <div className="view-bar">
                <Segmented
                  label={t("view.label")}
                  value={view}
                  options={VIEWS.map((value) => ({ value, label: t(`view.${value}`) }))}
                  onChange={(next) => setView(next)}
                />
                {undoButton}
              </div>
              {broken && view !== "json" && (
                <Notice
                  tone="warning"
                  actions={
                    <>
                      <Button onClick={() => setView("json")}>{t("editor.openJson")}</Button>
                      {rule && (
                        <Button variant="ghost" onClick={() => draft.change({ text: null })}>
                          {t("json.discard")}
                        </Button>
                      )}
                    </>
                  }
                >
                  {t(rule ? "editor.brokenJson" : "editor.onlyJson")}
                </Notice>
              )}
              {view === "json" ? (
                <Card>
                  <JsonView
                    readOnly={!write}
                    rule={rule}
                    text={text}
                    error={read?.error ?? null}
                    serverRule={broken ? serverRule : null}
                    onText={(written) => {
                      const { rule: made } = readText(t, written, base?.id);
                      const next = made ? { rule: made, text: null, work: workOf(made) } : { rule, text: written };
                      change(next);
                      return made;
                    }}
                    onUseServerRule={(made) => replace({ rule: made, text: null }, "converted")}
                    onDiscard={rule && (() => draft.change({ text: null }))}
                  />
                </Card>
              ) : (
                editing && (
                  <div inert={broken || !write} className={broken ? "waiting" : ""}>
                    {view === "blocks" ? (
                      <EditingContext value={editing}>
                        <Blocks missing={missing} />
                      </EditingContext>
                    ) : (
                      <Diagram rule={editing.rule} problems={marked} onOpen={open} />
                    )}
                  </div>
                )
              )}
            </div>
            <aside className="editor-side" aria-label={t("explain.title")}>
              <Explain check={check} paused={read !== null && read.value === null} problems={problems} unfinished={toComplete} onOpen={open} />
            </aside>
          </div>
        )}
      </div>
      <Suggestions />
    </div>
  );
}

/** Names of streams and fields that the server knows, offered while typing. */
function Suggestions() {
  const { data } = useLoad<unknown>("/v2/streams");
  const list = isObject(data) && Array.isArray(data.streams) ? data.streams.filter(isObject) : [];
  const streams = list.map((s) => String(s.name));
  const fields = new Set(list.flatMap((s) => (isObject(s.fields) ? Object.keys(s.fields) : [])));
  return (
    <>
      <datalist id="ps-streams">
        {streams.map((name) => (
          <option key={name} value={name} />
        ))}
      </datalist>
      <datalist id="ps-fields">
        {[...fields].map((name) => (
          <option key={name} value={name} />
        ))}
      </datalist>
    </>
  );
}
