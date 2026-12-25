import { useT } from "../../i18n";
import { addChild, getAt, move, setAt, wrap } from "../../rule/edit";
import { type Cmp, OPS, type Path, type Predicate } from "../../rule/model";
import { Button } from "../../ui";
import { useEditing } from "../context";
import { aliasesAt, removeCondition, valueFor } from "./edits";
import { IconButton, Menu, Select, Text } from "./inputs";
import { ValueInput } from "./Value";

function Actions({ path }: { path: Path }) {
  const t = useT();
  const { rule, edit, replace } = useEditing();
  const list = getAt(rule, path.slice(0, -1));
  const index = Number(path.at(-1));
  const negated = path.at(-1) === "item";
  const moved = (delta: number) => () =>
    edit(move(rule, path, delta), { path: [...path.slice(0, -1), index + delta] });
  const inner: Path = [...path, "items", 0];
  return (
    <div className="block-actions">
      <Menu
        label={t("condition.more")}
        items={[
          ...(Array.isArray(list) && index > 0 ? [{ label: t("block.up"), onSelect: moved(-1) }] : []),
          ...(Array.isArray(list) && index < list.length - 1
            ? [{ label: t("block.down"), onSelect: moved(1) }]
            : []),
          {
            label: t("condition.wrapAnd"),
            onSelect: () => edit(wrap(rule, path, "and"), { path: inner }),
          },
          {
            label: t("condition.wrapOr"),
            onSelect: () => edit(wrap(rule, path, "or"), { path: inner }),
          },
          ...(negated
            ? []
            : [
                {
                  label: t("condition.negate"),
                  onSelect: () => edit(wrap(rule, path, "not"), { path: [...path, "item"] }),
                },
              ]),
        ]}
      />
      <IconButton
        icon="trash"
        label={t("condition.remove")}
        onClick={() => replace(removeCondition(rule, path), "removed", { path: path.slice(0, -1) })}
      />
    </div>
  );
}

function Comparison({ node, path }: { node: Cmp; path: Path }) {
  const t = useT();
  const { rule, edit } = useEditing();
  const aliases = aliasesAt(rule, path);
  return (
    <div className="fields">
      <Text
        label={t("condition.field")}
        value={node.field}
        list="ps-fields"
        placeholder={t("condition.field.example")}
        onChange={(field) => edit(setAt(rule, [...path, "field"], field))}
      />
      <Select
        label={t("condition.op")}
        value={node.op}
        options={OPS.map((op) => ({ value: op, label: t(`operator.${op}`) }))}
        onChange={(op) => edit(setAt(rule, path, { ...node, op, value: valueFor(op, node.value) }))}
      />
      <ValueInput
        op={node.op}
        value={node.value}
        field={node.field}
        aliases={aliases}
        onChange={(value) => edit(setAt(rule, [...path, "value"], value))}
      />
    </div>
  );
}

export function Condition({ node, path }: { node: Predicate; path: Path }) {
  const t = useT();
  const { rule, edit, problems } = useEditing();
  const id = path.join(".");
  const frame = {
    "data-path": id,
    "data-problem": problems.has(id) || undefined,
    tabIndex: -1,
    role: "group",
  };
  if (node.kind === "cmp") {
    return (
      <div {...frame} className="condition" aria-label={t("condition.label")}>
        <Comparison node={node} path={path} />
        <Actions path={path} />
      </div>
    );
  }
  if (node.kind === "not") {
    return (
      <div {...frame} className="condition-group not" aria-label={t("condition.not")}>
        <header>
          <strong>{t("condition.not")}</strong>
          <Button variant="ghost" onClick={() => edit(setAt(rule, path, node.item), { path })}>
            {t("condition.unnegate")}
          </Button>
        </header>
        <Condition node={node.item} path={[...path, "item"]} />
      </div>
    );
  }
  const add = (kind: "cmp" | "or" | "and") => () =>
    edit(addChild(rule, path, kind), { path: [...path, "items", node.items.length] });
  return (
    <div {...frame} className={`condition-group ${node.kind}`} aria-label={t(`condition.${node.kind}`)}>
      <header>
        <Select
          label={t("condition.group")}
          value={node.kind}
          options={(["and", "or"] as const).map((kind) => ({ value: kind, label: t(`condition.${kind}`) }))}
          onChange={(kind) => edit(setAt(rule, [...path, "kind"], kind))}
        />
        <Actions path={path} />
      </header>
      {node.items.map((item, i) => (
        <div className="condition-item" key={i}>
          {i > 0 && <span className="joiner">{t(`rule.${node.kind}`)}</span>}
          <Condition node={item} path={[...path, "items", i]} />
        </div>
      ))}
      <div className="row tight">
        <Button variant="ghost" icon="plus" onClick={add("cmp")}>
          {t("condition.add")}
        </Button>
        <Button variant="ghost" icon="plus" onClick={add(node.kind === "and" ? "or" : "and")}>
          {t("condition.addGroup")}
        </Button>
      </div>
    </div>
  );
}

/** The conditions of an event or a window at `owner`, which has them in `where`. */
export function Where({ where, owner }: { where: Predicate | null | undefined; owner: Path }) {
  const t = useT();
  const { rule, edit } = useEditing();
  const path = [...owner, "where"];
  const group = where?.kind === "and" || where?.kind === "or";
  return (
    <div className="where">
      <span className="where-title">{t(where ? "condition.where" : "condition.none")}</span>
      {where && <Condition node={where} path={path} />}
      {!group && (
        <Button
          variant="ghost"
          icon="plus"
          onClick={() =>
            edit(addChild(rule, owner, "cmp"), { path: where ? [...path, "items", 1] : path })
          }
        >
          {t(where ? "condition.addAnother" : "condition.addFirst")}
        </Button>
      )}
    </div>
  );
}
