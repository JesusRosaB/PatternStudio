/** The shared components. Their look is in `styles/components.css`. */
import { useEffect, useId, useLayoutEffect, useRef } from "react";
import type {
  ButtonHTMLAttributes,
  InputHTMLAttributes,
  MouseEventHandler,
  ReactNode,
  Ref,
  RefObject,
} from "react";
import { useT } from "../i18n";
import { Icon, type IconName } from "./Icon";

export { Icon, type IconName };

export type Tone = "neutral" | "info" | "success" | "warning" | "danger";

const toneIcon: Record<Tone, IconName> = {
  neutral: "info",
  info: "info",
  success: "check",
  warning: "warning",
  danger: "warning",
};

interface ButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  ref?: Ref<HTMLButtonElement>;
  /** One "primary" per page or dialog: its main action. */
  variant?: "primary" | "secondary" | "ghost" | "danger";
  icon?: IconName;
  /** Shows a spinner and ignores clicks; the button keeps the focus. */
  busy?: boolean;
}

export function Button({
  variant = "secondary",
  icon,
  busy = false,
  type = "button",
  className = "",
  onClick,
  children,
  ...rest
}: ButtonProps) {
  return (
    <button
      {...rest}
      type={type}
      className={`button ${variant} ${className}`}
      aria-disabled={busy || undefined}
      onClick={(e) => {
        if (busy) e.preventDefault();
        else onClick?.(e);
      }}
    >
      {busy ? <span className="spinner" aria-hidden="true" /> : icon && <Icon name={icon} />}
      {children}
    </button>
  );
}

/** A link that looks like a button: for going somewhere, not for doing something. */
export function ButtonLink({
  href,
  variant = "secondary",
  icon,
  onClick,
  children,
}: Pick<ButtonProps, "variant" | "icon" | "children"> & {
  href: string;
  onClick?: MouseEventHandler<HTMLAnchorElement>;
}) {
  return (
    <a className={`button ${variant}`} href={href} onClick={onClick}>
      {icon && <Icon name={icon} />}
      {children}
    </a>
  );
}

export function PageHeader({
  title,
  intro,
  actions,
}: {
  title: string;
  intro?: ReactNode;
  actions?: ReactNode;
}) {
  return (
    <header className="page-header">
      <div>
        <h1>{title}</h1>
        {intro && <p>{intro}</p>}
      </div>
      {actions && <div className="row">{actions}</div>}
    </header>
  );
}

export function Card({
  title,
  actions,
  children,
}: {
  title?: string;
  actions?: ReactNode;
  children: ReactNode;
}) {
  const id = useId();
  return (
    <section className="card" aria-labelledby={title ? id : undefined}>
      {(title || actions) && (
        <header>
          {title && <h2 id={id}>{title}</h2>}
          {actions && <div className="row">{actions}</div>}
        </header>
      )}
      {children}
    </section>
  );
}

export function Badge({ tone = "neutral", children }: { tone?: Tone; children: ReactNode }) {
  return <span className={`badge ${tone}`}>{children}</span>;
}

/** A message in the page. A "danger" one is read out at once, the others when there is a pause. */
export function Notice({
  tone = "info",
  icon = toneIcon[tone],
  actions,
  children,
}: {
  tone?: Tone;
  icon?: IconName;
  actions?: ReactNode;
  children: ReactNode;
}) {
  return (
    <div className={`notice ${tone}`} role={tone === "danger" ? "alert" : "status"}>
      <Icon name={icon} />
      <div className="notice-text">{children}</div>
      {actions && <div className="row">{actions}</div>}
    </div>
  );
}

export function EmptyState({
  icon,
  title,
  actions,
  children,
}: {
  icon: IconName;
  title: string;
  actions?: ReactNode;
  children?: ReactNode;
}) {
  return (
    <div className="empty">
      <span className="empty-icon">
        <Icon name={icon} />
      </span>
      <h2>{title}</h2>
      {children && <p>{children}</p>}
      {actions && <div className="row">{actions}</div>}
    </div>
  );
}

export function Loading() {
  const t = useT();
  return (
    <p className="loading" role="status">
      <span className="spinner" aria-hidden="true" />
      {t("state.loading")}
    </p>
  );
}

interface FieldProps {
  label: string;
  hint?: ReactNode;
  error?: ReactNode;
  /** Gets the attributes that tie the control to its label, hint and error. */
  children(control: {
    id: string;
    "aria-describedby": string | undefined;
    "aria-invalid": true | undefined;
  }): ReactNode;
}

export function Field({ label, hint, error, children }: FieldProps) {
  const id = useId();
  const described = [error && `${id}-error`, hint && `${id}-hint`].filter(Boolean).join(" ");
  return (
    <div className="field">
      <label htmlFor={id}>{label}</label>
      {children({
        id,
        "aria-describedby": described || undefined,
        "aria-invalid": error ? true : undefined,
      })}
      {error && (
        <p className="field-error" id={`${id}-error`} role="alert">
          <Icon name="warning" />
          {error}
        </p>
      )}
      {hint && (
        <p className="field-hint" id={`${id}-hint`}>
          {hint}
        </p>
      )}
    </div>
  );
}

type TextFieldProps = Omit<FieldProps, "children"> &
  Omit<InputHTMLAttributes<HTMLInputElement>, "children" | "id">;

export function TextField({ label, hint, error, ...input }: TextFieldProps) {
  return (
    <Field label={label} hint={hint} error={error}>
      {(control) => <input type="text" {...input} {...control} />}
    </Field>
  );
}

/** A choice between a few options that are all visible: radio buttons, side by side. */
export function Segmented<V extends string>({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: V;
  options: readonly { value: V; label: string; lang?: string }[];
  onChange(value: V): void;
}) {
  const name = useId();
  return (
    <fieldset className="segmented">
      <legend>{label}</legend>
      <div>
        {options.map((o) => (
          <label key={o.value} lang={o.lang}>
            <input
              type="radio"
              name={name}
              value={o.value}
              checked={o.value === value}
              onChange={() => onChange(o.value)}
            />
            {o.label}
          </label>
        ))}
      </div>
    </fieldset>
  );
}

/** A modal dialog, open for as long as it is rendered. Escape calls `onClose`. The focus starts on
 * its first control; in a confirmation give `initialFocus` the safe button (React's `autoFocus` has
 * no effect here). */
export function Dialog({
  title,
  onClose,
  initialFocus,
  wide = false,
  children,
}: {
  title: string;
  onClose(): void;
  wide?: boolean;
  initialFocus?: RefObject<HTMLElement | null>;
  children: ReactNode;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const id = useId();
  const close = useRef(onClose);
  useEffect(() => {
    close.current = onClose;
  });
  useLayoutEffect(() => {
    const dialog = ref.current!;
    const onCloseEvent = () => {
      if (!dialog.open) close.current();
    };
    dialog.showModal();
    initialFocus?.current?.focus();
    dialog.addEventListener("close", onCloseEvent);
    return () => {
      dialog.removeEventListener("close", onCloseEvent);
      dialog.close(); // before it leaves the page: the browser then gives the focus back
    };
  }, []);
  return (
    <dialog ref={ref} aria-labelledby={id} className={wide ? "wide" : undefined}>
      <h1 id={id}>{title}</h1>
      {children}
    </dialog>
  );
}

/** A question before something that cannot be undone. The safe answer has the focus. */
export function ConfirmDialog({
  title,
  confirm,
  onConfirm,
  onCancel,
  children,
}: {
  title: string;
  confirm: string;
  onConfirm(): void;
  onCancel(): void;
  children: ReactNode;
}) {
  const t = useT();
  const cancel = useRef<HTMLButtonElement>(null);
  return (
    <Dialog title={title} onClose={onCancel} initialFocus={cancel}>
      <div className="stack">
        {children}
        <div className="row end">
          <Button variant="danger" onClick={onConfirm}>
            {confirm}
          </Button>
          <Button ref={cancel} onClick={onCancel}>
            {t("action.cancel")}
          </Button>
        </div>
      </div>
    </Dialog>
  );
}

/** A button with only an icon; its label is also its tooltip. */
export function IconButton({
  icon,
  label,
  expanded,
  disabled = false,
  control,
  onClick,
}: {
  icon: IconName;
  label: string;
  expanded?: boolean;
  disabled?: boolean;
  /** For the editor, which moves the focus after an edit */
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
