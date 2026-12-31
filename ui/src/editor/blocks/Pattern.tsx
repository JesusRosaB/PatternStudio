import { useState } from "react";
import { useT } from "../../i18n";
import { describePredicate } from "../../rule/describe";
import { addChild, getAt, move, removeAt, setAt } from "../../rule/edit";
import {
  AGGREGATORS,
  type AllOf,
  type AnyOf,
  CONTIGUITIES,
  EMITS,
  type EventNode,
  type Path,
  PATTERN_KINDS,
  type PatternNode,
  type Quantifier,
  type SequenceNode,
  type Step,
  WINDOW_OPS,
  WINDOW_TYPES,
  type WindowNode,
} from "../../rule/model";
import { Button, Icon, IconButton } from "../../ui";
import { useEditing } from "../context";
import { Where } from "./Condition";
import { convert, forbid, type Times as TimesKind, timesOf, withOp, withTimes } from "./edits";
import { Duration, NumberInput, Select, Text } from "./inputs";
import { ValueInput } from "./Value";

function EventFields({ node, path, named = true }: { node: EventNode; path: Path; named?: boolean }) {
  const t = useT();
  const { rule, edit } = useEditing();
  return (
    <>
      <div className="fields">
        <Text
          label={t("event.stream")}
          value={node.stream ?? "default"}
          list="ps-streams"
          onChange={(stream) => edit(setAt(rule, [...path, "stream"], stream))}
        />
        {named && (
          <Text
            label={t("event.alias")}
            value={node.alias ?? ""}
            placeholder={t("event.alias.hint")}
            onChange={(alias) => edit(setAt(rule, [...path, "alias"], alias || null))}
          />
        )}
      </div>
      <Where where={node.where} owner={path} />
    </>
  );
}

const TIMES: readonly TimesKind[] = ["once", "optional", "exactly", "atLeast", "between"];

/** How often a step repeats. */
function Times({ step, path }: { step: Step; path: Path }) {
  const t = useT();
  const { rule, edit, choose } = useEditing();
  const { quantifier: q } = step;
  // While a number is written, 1 or two equal ones do not turn one choice into another. This holds
  // for the quantifier made here, not for another step that takes this place.
  const [chosen, setChosen] = useState<{ times: TimesKind; q: Quantifier | null } | null>(null);
  const { min = 1, max = 1 } = q ?? {};
  const times = chosen && chosen.q === (q ?? null) ? chosen.times : timesOf(q);
  const place = [...path, "quantifier"];
  const set = (change: Pick<Quantifier, "min" | "max">) => {
    const next = { ...q, ...change };
    setChosen({ times, q: next });
    edit(setAt(rule, place, next));
  };
  const pick = (as: TimesKind) =>
    choose(`${path.join(".")} times`, (from) => {
      const old = getAt(from, place) as Quantifier | null | undefined;
      const same = as === timesOf(old);
      const next = same ? (old ?? null) : withTimes(old, as);
      setChosen({ times: as, q: next });
      return same ? from : setAt(from, place, next);
    });
  const count = t("step.count");
  return (
    <>
      <Select
        label={t("step.times")}
        value={times}
        options={TIMES.map((value) => ({ value, label: t(`times.${value}`) }))}
        onChange={pick}
      />
      {times === "exactly" && (
        <NumberInput whole label={count} value={min} onChange={(n) => set({ min: n!, max: n })} />
      )}
      {times === "atLeast" && (
        <NumberInput whole label={count} value={min} onChange={(n) => set({ min: n! })} />
      )}
      {times === "between" && (
        <>
          <NumberInput whole label={t("value.from")} value={min} onChange={(n) => set({ min: n! })} />
          <NumberInput whole label={t("value.to")} value={max} onChange={(n) => set({ max: n })} />
        </>
      )}
    </>
  );
}

/** What the blocks show and do not edit. */
function FixedPart({ step }: { step: Step }) {
  const t = useT();
  const { openJson } = useEditing();
  const { until = null, greedy = true } = step.quantifier ?? {};
  if (until === null && greedy) return null;
  return (
    <div className="fixed-part">
      <Icon name="lock" />
      <span>
        {[
          until && t("step.until", { condition: describePredicate(t, until) }),
          !greedy && t("step.notGreedy"),
        ]
          .filter(Boolean)
          .join(" · ")}
        <small>{t("step.onlyJson")}</small>
      </span>
      <Button variant="ghost" onClick={openJson}>
        {t("editor.editJson")}
      </Button>
    </div>
  );
}

function StepBlock({ step, path, count }: { step: Step; path: Path; count: number }) {
  const t = useT();
  const { rule, edit, choose, problems } = useEditing();
  const index = Number(path.at(-1));
  const id = path.join(".");
  const forbidden = step.mode === "not";
  const eventPath = [...path, "event"];

  const setMode = (mode: "match" | "not") =>
    choose(`${id} mode`, (from) => {
      const old = getAt(from, path) as Step;
      if ((old.mode ?? "match") === mode) return from;
      return setAt(from, path, mode === "not" ? forbid(old) : { ...old, mode });
    });
  return (
    <li
      className={`step ${forbidden ? "forbidden" : ""}`}
      data-path={id}
      data-problem={problems.has(id) || problems.has(eventPath.join(".")) || undefined}
      tabIndex={-1}
      aria-label={t("step.label", { n: index + 1 })}
    >
      <span className="step-number" aria-hidden="true">
        {forbidden ? <Icon name="cross" /> : index + 1}
      </span>
      <header>
        <div className="fields">
          <Select
            label={t("step.label", { n: index + 1 })}
            value={step.mode ?? "match"}
            options={[
              { value: "match", label: t("step.match") },
              { value: "not", label: t("step.not"), disabled: index === 0 && !forbidden },
            ]}
            onChange={setMode}
          />
          {!forbidden && <Times step={step} path={path} />}
          {/* for the first step it only says how its repetitions follow each other */}
          {!forbidden && (index > 0 || timesOf(step.quantifier) !== "once") && (
            <Select
              label={t("step.contiguity")}
              value={step.contiguity ?? "relaxed"}
              options={CONTIGUITIES.map((value) => ({ value, label: t(`step.contiguity.${value}`) }))}
              onChange={(value) => edit(setAt(rule, [...path, "contiguity"], value))}
            />
          )}
        </div>
        <Movers path={path} index={index} count={count} />
      </header>
      <FixedPart step={step} />
      <EventFields node={step.event} path={eventPath} named={!forbidden} />
    </li>
  );
}

/** Up, down and remove for an item of a list of steps or patterns. The last one stays. */
function Movers({ path, index, count }: { path: Path; index: number; count: number }) {
  const t = useT();
  const { rule, edit, replace } = useEditing();
  const to = (delta: number, control: "up" | "down") => () =>
    edit(move(rule, path, delta), { path: [...path.slice(0, -1), index + delta], control });
  return (
    <div className="block-actions">
      <IconButton icon="up" control="up" label={t("block.up")} disabled={index === 0} onClick={to(-1, "up")} />
      <IconButton
        icon="down"
        control="down"
        label={t("block.down")}
        disabled={index === count - 1}
        onClick={to(1, "down")}
      />
      <IconButton
        icon="trash"
        label={t("block.remove")}
        disabled={count === 1}
        onClick={() => replace(removeAt(rule, path), "removed", { path: path.slice(0, -2) })}
      />
    </div>
  );
}

function Within({ node, path }: { node: SequenceNode | AllOf; path: Path }) {
  const t = useT();
  const { rule, edit } = useEditing();
  return (
    <div className="fields">
      <Duration
        label={t("pattern.within")}
        value={node.within_ms}
        empty={null}
        placeholder={t("pattern.noLimit")}
        onChange={(ms) => edit(setAt(rule, [...path, "within_ms"], ms))}
      />
    </div>
  );
}

function SequenceFields({ node, path }: { node: SequenceNode; path: Path }) {
  const t = useT();
  const { rule, edit } = useEditing();
  return (
    <>
      <Within node={node} path={path} />
      <ol className="steps">
        {node.steps.map((step, i) => (
          <StepBlock key={i} step={step} path={[...path, "steps", i]} count={node.steps.length} />
        ))}
      </ol>
      <Button
        icon="plus"
        className="add-step"
        onClick={() => edit(addChild(rule, path, "event"), { path: [...path, "steps", node.steps.length] })}
      >
        {t("step.add")}
      </Button>
    </>
  );
}

function WindowFields({ node, path }: { node: WindowNode; path: Path }) {
  const t = useT();
  const { rule, edit, choose } = useEditing();
  const { type } = node.window;
  const length = type === "session" ? "gap_ms" : "size_ms";
  return (
    <>
      <div className="fields">
        <Select
          label={t("window.agg")}
          value={node.agg}
          options={AGGREGATORS.map((value) => ({ value, label: t(`agg.${value}`) }))}
          onChange={(agg) => edit(setAt(rule, [...path, "agg"], agg))}
        />
        <Text
          label={t("window.field")}
          value={node.field}
          list="ps-fields"
          placeholder={t("condition.field.example")}
          onChange={(field) => edit(setAt(rule, [...path, "field"], field))}
        />
        <Select
          label={t("condition.op")}
          value={node.op}
          options={WINDOW_OPS.map((op) => ({ value: op, label: t(`operator.${op}`) }))}
          onChange={(op) => choose(`${path.join(".")} op`, (from) => withOp(from, path, op))}
        />
        <ValueInput
          op={node.op}
          value={node.value}
          field=""
          aliases={[]}
          path={[...path, "value"]}
        />
      </div>
      <div className="fields">
        <Select
          label={t("window.type")}
          value={type}
          options={WINDOW_TYPES.map((value) => ({ value, label: t(`window.type.${value}`) }))}
          onChange={(next) => {
            const { size_ms = null, gap_ms = null } = node.window;
            const ms = size_ms ?? gap_ms ?? 60_000;
            const sizes = next === "session" ? { size_ms: null, gap_ms: ms } : { size_ms: ms, gap_ms: null };
            // a sliding window alerts at every event only; leaving it, the window alerts when it closes
            const emit = next === "sliding" ? "every_event" : type === "sliding" ? "on_close" : node.emit;
            const window = { ...node.window, type: next, ...sizes };
            const changed = setAt(setAt(rule, [...path, "window"], window), [...path, "emit"], emit);
            edit(changed);
          }}
        />
        {type !== "sliding" && (
          <Select
            label={t("window.emit")}
            value={node.emit ?? "on_close"}
            options={EMITS.map((value) => ({ value, label: t(`window.emit.${value}`) }))}
            onChange={(emit) => edit(setAt(rule, [...path, "emit"], emit))}
          />
        )}
        <Duration
          label={t(type === "session" ? "window.gap" : "window.size")}
          value={node.window[length]}
          onChange={(ms) => edit(setAt(rule, [...path, "window", length], ms))}
        />
        <Text
          label={t("event.stream")}
          value={node.stream ?? "default"}
          list="ps-streams"
          onChange={(stream) => edit(setAt(rule, [...path, "stream"], stream))}
        />
      </div>
      <p className="field-hint">{t(`window.hint.${type}`)}</p>
      <Where where={node.where} owner={path} />
    </>
  );
}

const ADDABLE = ["event", "sequence", "window"] as const;

function GroupFields({ node, path }: { node: AllOf | AnyOf; path: Path }) {
  const t = useT();
  const { rule, edit } = useEditing();
  return (
    <>
      {node.kind === "all_of" && <Within node={node} path={path} />}
      <div className="parts">
        {node.items.map((item, i) => (
          <PatternBlock
            key={i}
            node={item}
            path={[...path, "items", i]}
            place={{ index: i, count: node.items.length }}
          />
        ))}
      </div>
      <div className="row tight">
        {ADDABLE.map((kind) => (
          <Button
            key={kind}
            variant="ghost"
            icon="plus"
            onClick={() => edit(addChild(rule, path, kind), { path: [...path, "items", node.items.length] })}
          >
            {t(`pattern.add.${kind}`)}
          </Button>
        ))}
      </div>
    </>
  );
}

export function PatternBlock({
  node,
  path,
  place,
}: {
  node: PatternNode;
  path: Path;
  /** Among the parts of a group */
  place?: { index: number; count: number };
}) {
  const t = useT();
  const { choose, problems } = useEditing();
  const id = path.join(".");
  return (
    <section
      className={`block ${node.kind}`}
      data-path={id}
      data-problem={problems.has(id) || undefined}
      tabIndex={-1}
      aria-label={t(`kind.${node.kind}`)}
    >
      <header>
        <span className="block-icon">
          <Icon name={node.kind} />
        </span>
        <Select
          label={t(place ? "pattern.part" : "pattern.kind")}
          value={node.kind}
          options={PATTERN_KINDS.map((kind) => ({ value: kind, label: t(`kind.${kind}`) }))}
          onChange={(kind) => choose(`${id} kind`, (from) => convert(from, path, kind))}
        />
        {place && <Movers path={path} {...place} />}
      </header>
      {node.kind === "event" && <EventFields node={node} path={path} />}
      {node.kind === "sequence" && <SequenceFields node={node} path={path} />}
      {node.kind === "window" && <WindowFields node={node} path={path} />}
      {(node.kind === "all_of" || node.kind === "any_of") && <GroupFields node={node} path={path} />}
    </section>
  );
}
