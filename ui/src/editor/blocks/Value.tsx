import { isNumeric } from "../../api/json";
import { useT } from "../../i18n";
import { describeValue } from "../../rule/describe";
import { getAt, setAt } from "../../rule/edit";
import { type Cmp, isRef, type Json, type Op, type Path } from "../../rule/model";
import { Button, IconButton } from "../../ui";
import { useEditing } from "../context";
import { NumberInput, parseNumber, Select, Text } from "./inputs";

type Value = Cmp["value"];
type Type = "text" | "number" | "boolean" | "ref" | "other";

function typeOf(value: Value): Type {
  if (typeof value === "string") return "text";
  if (isNumeric(value)) return "number";
  if (typeof value === "boolean") return "boolean";
  return isRef(value) ? "ref" : "other";
}

function toType(type: Type, old: Value, alias: string, field: string): Value {
  if (type === typeOf(old)) return old;
  const text = typeof old === "string" || typeof old === "boolean" || isNumeric(old) ? String(old) : "";
  switch (type) {
    case "text":
      return text;
    case "number":
      return parseNumber(text) ?? 0;
    case "boolean":
      return text !== "false";
    case "ref":
      return { ref: `${alias}.${field}` };
    case "other":
      return old;
  }
}

/** What JSON can hold and these controls cannot edit: shown, not lost. */
function Other({ value }: { value: Value }) {
  const t = useT();
  const { openJson } = useEditing();
  return (
    <span className="mini">
      <span>{t("value.label")}</span>
      <span className="row tight">
        <code className="other-value">{describeValue(value)}</code>
        <Button variant="ghost" onClick={openJson}>
          {t("editor.editJson")}
        </Button>
      </span>
    </span>
  );
}

function RefInput({
  value,
  aliases,
  onChange,
}: {
  value: string;
  aliases: string[];
  onChange(value: Value): void;
}) {
  const t = useT();
  const dot = value.indexOf(".");
  const alias = dot < 0 ? value : value.slice(0, dot);
  const field = dot < 0 ? "" : value.slice(dot + 1);
  const names = aliases.includes(alias) ? aliases : [alias, ...aliases];
  return (
    <>
      <Select
        label={t("value.step")}
        value={alias}
        options={names.map((name) => ({ value: name, label: name }))}
        onChange={(next) => onChange({ ref: `${next}.${field}` })}
      />
      <Text
        label={t("value.stepField")}
        value={field}
        list="ps-fields"
        onChange={(next) => onChange({ ref: `${alias}.${next}` })}
      />
    </>
  );
}

/** One value with its type: text, number, yes or no, or the field of an earlier step. */
function One({
  value,
  field,
  aliases,
  path,
}: {
  value: Value;
  field: string;
  aliases: string[];
  path: Path;
}) {
  const t = useT();
  const { rule, edit, choose } = useEditing();
  const onChange = (next: Value) => edit(setAt(rule, path, next));
  const type = typeOf(value);
  const types: Type[] = ["text", "number", "boolean"];
  if (type === "ref" || aliases.length > 0) types.push("ref");
  if (type === "other") types.push("other");
  return (
    <>
      <Select
        label={t("value.type")}
        value={type}
        options={types.map((v) => ({ value: v, label: t(`value.type.${v}`) }))}
        onChange={(next) =>
          choose(`${path.join(".")} type`, (from) => {
            const old = getAt(from, path) as Value;
            const made = toType(next, old, aliases[0] ?? "", field);
            return made === old ? from : setAt(from, path, made);
          })
        }
      />
      {type === "text" && (
        <Text label={t("value.label")} value={value as string} onChange={onChange} />
      )}
      {type === "number" && (
        <NumberInput label={t("value.label")} value={value as number} onChange={onChange} />
      )}
      {type === "boolean" && (
        <Select
          label={t("value.label")}
          value={value ? "true" : "false"}
          options={[
            { value: "true", label: t("value.true") },
            { value: "false", label: t("value.false") },
          ]}
          onChange={(next) => onChange(next === "true")}
        />
      )}
      {isRef(value) && <RefInput value={value.ref} aliases={aliases} onChange={onChange} />}
      {type === "other" && <Other value={value} />}
    </>
  );
}

function Range({ value, path }: { value: Json[]; path: Path }) {
  const t = useT();
  const { rule, edit } = useEditing();
  const [low, high] = value;
  return (
    <>
      <NumberInput
        label={t("value.from")}
        value={low as number}
        onChange={(n) => edit(setAt(rule, [...path, 0], n))}
      />
      <NumberInput
        label={t("value.to")}
        value={high as number}
        onChange={(n) => edit(setAt(rule, [...path, 1], n))}
      />
    </>
  );
}

function List({ value, path }: { value: Json[]; path: Path }) {
  const t = useT();
  const { rule, edit, replace } = useEditing();
  return (
    <div className="value-list" role="group" aria-label={t("value.list")}>
      {value.map((item, i) => (
        <div className="fields" key={i}>
          <One value={item} field="" aliases={[]} path={[...path, i]} />
          <IconButton
            icon="trash"
            label={t("value.removeItem", { n: i + 1 })}
            disabled={value.length === 1}
            onClick={() => replace(setAt(rule, path, value.toSpliced(i, 1)), "removed")}
          />
        </div>
      ))}
      <Button
        variant="ghost"
        icon="plus"
        onClick={() => edit(setAt(rule, path, [...value, isNumeric(value.at(-1)) ? 0 : ""]))}
      >
        {t("value.addItem")}
      </Button>
    </div>
  );
}

export function ValueInput({
  op,
  value,
  field,
  aliases,
  path,
}: {
  op: Op;
  value: Value;
  field: string;
  aliases: string[];
  /** Where the value is in the rule */
  path: Path;
}) {
  if (op === "exists") return null;
  if (op === "between" && Array.isArray(value) && value.length === 2 && value.every(isNumeric)) {
    return <Range value={value} path={path} />;
  }
  if (op === "in" && Array.isArray(value) && value.length > 0) {
    return <List value={value} path={path} />;
  }
  return <One value={value} field={field} aliases={aliases} path={path} />;
}
