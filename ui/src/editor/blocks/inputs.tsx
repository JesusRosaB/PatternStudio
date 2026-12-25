/** Small labelled controls for the blocks. */
import { useId, useState, type InputHTMLAttributes, type ReactNode } from "react";
import { parseJson } from "../../api/json";
import { type T, useT } from "../../i18n";
import type { Num } from "../../rule/model";
import { Icon, IconButton } from "../../ui";

function Mini({ label, error, children }: { label: string; error?: string | undefined; children: ReactNode }) {
  return (
    <label className="mini">
      <span>{label}</span>
      {children}
      {error && (
        <span className="field-error" role="alert">
          {error}
        </span>
      )}
    </label>
  );
}

type TextProps = Omit<InputHTMLAttributes<HTMLInputElement>, "onChange" | "value"> & {
  label: string;
  value: string;
  onChange(value: string): void;
};

export function Text({ label, onChange, ...input }: TextProps) {
  // an input would drop the line breaks
  if (/[\r\n]/.test(input.value)) {
    return (
      <Mini label={label}>
        <textarea spellCheck={false} value={input.value} onChange={(e) => onChange(e.target.value)} />
      </Mini>
    );
  }
  return (
    <Mini label={label}>
      <input type="text" spellCheck={false} {...input} onChange={(e) => onChange(e.target.value)} />
    </Mini>
  );
}

export function Select<V extends string>({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: V;
  options: readonly { value: V; label: string; disabled?: boolean }[];
  onChange(value: V): void;
}) {
  return (
    <Mini label={label}>
      <select value={value} onChange={(e) => onChange(e.target.value as V)}>
        {options.map((o) => (
          <option key={o.value} value={o.value} disabled={o.disabled}>
            {o.label}
          </option>
        ))}
      </select>
    </Mini>
  );
}

const NUMBER = /^-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?$/;

// 1 250 or 1.25? It depends on the country, and a wrong guess is a wrong rule.
const UNCLEAR = /^(-?[1-9]\d{0,2}),(\d{3})$/;

/** The number a user wrote, with its digits; also with a decimal comma. `null`: not a number. */
export function parseNumber(text: string): Num | null {
  if (UNCLEAR.test(text.trim())) return null;
  const plain = text.trim().replace(/^(-?\d+),(\d+)$/, "$1.$2");
  return NUMBER.test(plain) ? (parseJson(plain) as Num) : null;
}

/** What to say about a text with a comma that can mean two things, or else `otherwise`. */
function numberError(t: T, text: string, otherwise: string): string {
  const [, whole, rest] = UNCLEAR.exec(text.trim()) ?? [];
  return whole ? t("input.comma", { whole: `${whole}${rest}`, decimal: `${whole}.${rest}` }) : otherwise;
}

/** Leads to the first number under `root` that is not finished, if there is one. */
export function focusUnfinished(root: HTMLElement | null): boolean {
  const input = root?.querySelector<HTMLElement>("[data-unfinished]");
  input?.focus();
  return !!input;
}

const same = (a: unknown, b: unknown) => String(a) === String(b);

/**
 * A number. What is written stays in the box while it is not a number, also after the user leaves
 * it. Until then the rule has the number from before, not one that was only on the way.
 */
export function NumberInput({
  label,
  value,
  whole = false,
  empty,
  placeholder,
  onChange,
}: {
  label: string;
  value: Num | null | undefined;
  whole?: boolean;
  /** What an empty box means; without it the box may not be empty. */
  empty?: Num | null;
  placeholder?: string;
  onChange(value: Num | null): void;
}) {
  const t = useT();
  const [typed, setTyped] = useState<{ text: string; value: Num | null; bad: boolean; before: Num | null } | null>(
    null,
  );
  const own = typed && same(typed.value, value ?? null) ? typed : null;

  function change(text: string) {
    const n = text.trim() === "" && empty !== undefined ? empty : parseNumber(text);
    const good =
      (n !== null && (!whole || /^-?\d+$/.test(String(n)))) || (text.trim() === "" && empty === null);
    const before = own ? own.before : (value ?? null);
    const next = good ? n : before;
    setTyped({ text, value: next, bad: !good, before });
    if (!same(next, value ?? null)) onChange(next);
  }
  return (
    <Mini label={label} error={own?.bad ? numberError(t, own.text, t(whole ? "input.whole" : "input.number")) : undefined}>
      <input
        type="text"
        inputMode="decimal"
        className="short"
        placeholder={placeholder}
        value={own ? own.text : String(value ?? "")}
        aria-invalid={own?.bad || undefined}
        data-unfinished={own?.bad || undefined}
        onChange={(e) => change(e.target.value)}
        onBlur={() => !own?.bad && setTyped(null)}
      />
    </Mini>
  );
}

const UNITS = [
  ["d", 86_400_000],
  ["h", 3_600_000],
  ["min", 60_000],
  ["s", 1000],
  ["ms", 1],
] as const;
type Unit = (typeof UNITS)[number][0];
const sizeOf = (unit: Unit) => UNITS.find(([u]) => u === unit)![1];

function split(ms: Num | null | undefined, unit?: Unit): { text: string; unit: Unit } {
  if (ms === null || ms === undefined) return { text: "", unit: unit ?? "min" };
  const n = Number(String(ms));
  if (typeof ms !== "number" || !Number.isSafeInteger(n)) return { text: String(ms), unit: "ms" };
  if (n === 0) return { text: "0", unit: unit ?? "s" };
  const best = UNITS.find(([, size]) => n % size === 0)!;
  return { text: String(n / best[1]), unit: best[0] };
}

/** A length of time as a number and a unit; the rule has milliseconds. */
export function Duration({
  label,
  value,
  empty,
  placeholder,
  onChange,
}: {
  label: string;
  value: Num | null | undefined;
  empty?: Num | null;
  placeholder?: string;
  onChange(ms: Num | null): void;
}) {
  const t = useT();
  const id = useId();
  const [typed, setTyped] = useState<{
    text: string;
    unit: Unit;
    ms: Num | null;
    bad: boolean;
    before: Num | null;
  } | null>(null);
  const own = typed && same(typed.ms, value ?? null) ? typed : null;
  const { text, unit } = own ?? split(value);

  function change(text: string, unit: Unit, chosen = false) {
    let ms: Num | null;
    let good: boolean;
    if (text.trim() === "") {
      ms = empty ?? null;
      good = empty !== undefined;
    } else {
      const n = parseNumber(text);
      // in milliseconds the digits stay as they are, however many
      ms = n === null || unit === "ms" ? n : Math.round(Number(n) * sizeOf(unit) * 1e6) / 1e6;
      good = ms !== null && /^\d+$/.test(String(ms));
    }
    const before = own ? own.before : (value ?? null);
    const next = good ? ms : before;
    setTyped({ text, unit, ms: next, bad: !good, before: chosen ? next : before });
    if (!same(next, value ?? null)) onChange(next);
  }
  return (
    <div className="mini" role="group" aria-label={label}>
      <label htmlFor={id}>{label}</label>
      <span className="duration">
        <input
          id={id}
          type="text"
          inputMode="decimal"
          className="short"
          placeholder={placeholder}
          value={text}
          aria-invalid={own?.bad || undefined}
          onChange={(e) => change(e.target.value, unit)}
          data-unfinished={own?.bad || undefined}
          // the text and the unit stay as written; a later mistake goes back to this length
          onBlur={() => own && !own.bad && setTyped({ ...own, before: own.ms })}
        />
        <select
          aria-label={t("input.unit")}
          value={unit}
          onChange={(e) => change(text, e.target.value as Unit, true)}
        >
          {UNITS.toReversed().map(([u]) => (
            <option key={u} value={u}>
              {t(`unit.${u}`)}
            </option>
          ))}
        </select>
      </span>
      {own?.bad && (
        <span className="field-error" role="alert">
          {numberError(t, text, t("input.duration"))}
        </span>
      )}
    </div>
  );
}

/** A list of short texts, such as tags. Enter or a comma adds what is written. */
export function Chips({
  label,
  hint,
  placeholder,
  values,
  list,
  onChange,
}: {
  label: string;
  hint?: string;
  placeholder?: string;
  values: readonly string[];
  list?: string;
  onChange(values: string[]): void;
}) {
  const t = useT();
  const id = useId();
  const [text, setText] = useState("");
  function add() {
    const value = text.trim();
    setText("");
    if (value !== "" && !values.includes(value)) onChange([...values, value]);
  }
  return (
    <div className="mini chips">
      <label htmlFor={id}>{label}</label>
      <div className="chip-box">
        {values.map((value, i) => (
          <span className="chip" key={`${i} ${value}`}>
            {value}
            <button
              type="button"
              aria-label={t("input.removeItem", { name: value })}
              onClick={() => onChange(values.filter((_, k) => k !== i))}
            >
              <Icon name="cross" />
            </button>
          </span>
        ))}
        <input
          id={id}
          type="text"
          spellCheck={false}
          list={list}
          placeholder={values.length === 0 ? placeholder : undefined}
          aria-describedby={hint ? `${id}-hint` : undefined}
          value={text}
          onChange={(e) => setText(e.target.value)}
          onBlur={add}
          onKeyDown={(e) => {
            if ((e.key === "Enter" || e.key === ",") && !e.nativeEvent.isComposing) {
              e.preventDefault();
              add();
            }
          }}
        />
      </div>
      {hint && (
        <span className="field-hint" id={`${id}-hint`}>
          {hint}
        </span>
      )}
    </div>
  );
}

/** A button that shows more buttons. Escape, a choice, or leaving it closes them. */
export function Menu({
  label,
  items,
}: {
  label: string;
  items: { label: string; onSelect(): void }[];
}) {
  const [open, setOpen] = useState(false);
  if (items.length === 0) return null;
  return (
    <div
      className="menu"
      onKeyDown={(e) => {
        if (e.key !== "Escape" || !open) return;
        e.stopPropagation();
        setOpen(false);
        e.currentTarget.querySelector("button")?.focus();
      }}
      onBlur={(e) => {
        if (!e.currentTarget.contains(e.relatedTarget)) setOpen(false);
      }}
    >
      <IconButton icon="more" label={label} expanded={open} onClick={() => setOpen(!open)} />
      {open && (
        <div className="menu-items">
          {items.map((item) => (
            <button
              type="button"
              key={item.label}
              onClick={() => {
                setOpen(false);
                item.onSelect();
              }}
            >
              {item.label}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}
