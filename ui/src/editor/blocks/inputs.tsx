/** Small labelled controls for the blocks. */
import { useId, useState, type InputHTMLAttributes, type ReactNode } from "react";
import { parseJson } from "../../api/json";
import { useT } from "../../i18n";
import type { Num } from "../../rule/model";
import { Icon } from "../../ui";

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

/** The number a user wrote, with its digits; also with a decimal comma. `null`: not a number. */
export function parseNumber(text: string): Num | null {
  const plain = text.trim().replace(/^(-?\d+),(\d+)$/, "$1.$2");
  return NUMBER.test(plain) ? (parseJson(plain) as Num) : null;
}

const same = (a: unknown, b: unknown) => String(a) === String(b);

/**
 * A number. What is written stays in the box while it is not a number yet; the rule keeps the last
 * good one, which comes back when the user leaves the box.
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
  const [typed, setTyped] = useState<{ text: string; value: unknown; bad: boolean } | null>(null);
  const own = typed && same(typed.value, value ?? null) ? typed : null;

  function change(text: string) {
    const n = text.trim() === "" && empty !== undefined ? empty : parseNumber(text);
    const good =
      (n !== null && (!whole || /^-?\d+$/.test(String(n)))) || (text.trim() === "" && empty === null);
    setTyped({ text, value: good ? n : (value ?? null), bad: !good });
    if (good) onChange(n);
  }
  return (
    <Mini label={label} error={own?.bad ? t(whole ? "input.whole" : "input.number") : undefined}>
      <input
        type="text"
        inputMode="decimal"
        className="short"
        placeholder={placeholder}
        value={own ? own.text : String(value ?? "")}
        aria-invalid={own?.bad || undefined}
        onChange={(e) => change(e.target.value)}
        onBlur={() => setTyped(null)}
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
  const [typed, setTyped] = useState<{ text: string; unit: Unit; ms: unknown; bad: boolean } | null>(null);
  const own = typed && same(typed.ms, value ?? null) ? typed : null;
  const { text, unit } = own ?? split(value);

  function change(text: string, unit: Unit) {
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
    setTyped({ text, unit, ms: good ? ms : (value ?? null), bad: !good });
    if (good && !same(ms, value ?? null)) onChange(ms);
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
          onBlur={() => own?.bad && setTyped(null)}
        />
        <select
          aria-label={t("input.unit")}
          value={unit}
          onChange={(e) => change(text, e.target.value as Unit)}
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
          {t("input.duration")}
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

export function IconButton({
  icon,
  label,
  expanded,
  disabled = false,
  control,
  onClick,
}: {
  icon: "up" | "down" | "trash" | "more";
  label: string;
  expanded?: boolean;
  disabled?: boolean;
  control?: "up" | "down";
  onClick(): void;
}) {
  return (
    <button
      type="button"
      className="icon-button"
      aria-label={label}
      title={label}
      aria-expanded={expanded}
      disabled={disabled}
      data-control={control}
      onClick={onClick}
    >
      <Icon name={icon} />
    </button>
  );
}
