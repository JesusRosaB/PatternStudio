import { type FormEvent, useState } from "react";
import { api, type ApiError, type Schema } from "../api/client";
import { useLoad } from "../api/useLoad";
import { errorText, type MessageKey, useT } from "../i18n";
import { Button, Card, ConfirmDialog, Dialog, IconButton, Loading, Notice, TextField } from "../ui";
import { useCan } from "../state/session";
import { LoadError } from "./LoadError";

type Stream = Schema<"StreamOut">;
type FieldType = Schema<"StreamBody">["fields"][string];
const TYPES: readonly FieldType[] = ["string", "number", "boolean", "any"];

const pathOf = (name: string) => `/v2/streams/${encodeURIComponent(name)}`;
const typeText = (type: string) => `streams.type.${type}` as MessageKey;

async function isTaken(name: string): Promise<boolean> {
  try {
    await api.get(pathOf(name));
    return true;
  } catch (cause) {
    if ((cause as ApiError).code === "stream_not_found") return false;
    throw cause;
  }
}

interface Row {
  key: number;
  name: string;
  type: FieldType;
}

let keys = 0;
const newRow = (name = "", type: FieldType = "string"): Row => ({ key: keys++, name, type });

function StreamForm({
  stream,
  onSaved,
  onClose,
}: {
  /** `null`: a new one */
  stream: Stream | null;
  onSaved(): void;
  onClose(): void;
}) {
  const t = useT();
  const [name, setName] = useState(stream?.name ?? "");
  const [description, setDescription] = useState(stream?.description ?? "");
  const [rows, setRows] = useState<Row[]>(() => {
    const own = Object.entries(stream?.fields ?? {}).map(([field, type]) => newRow(field, type as FieldType));
    return own.length > 0 ? own : [newRow()];
  });
  const [nameError, setNameError] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  const change = (key: number, part: Partial<Row>) =>
    setRows((now) => now.map((row) => (row.key === key ? { ...row, ...part } : row)));

  async function save(e: FormEvent) {
    e.preventDefault();
    if (saving) return;
    const id = name.trim();
    const bad = !/^[A-Za-z0-9_.-]{1,64}$/.test(id) || /^\.\.?$/.test(id); // a browser resolves . and ..
    setNameError(bad ? t("streams.name.bad") : null);
    const fields = rows.map((row) => ({ ...row, name: row.name.trim() })).filter((row) => row.name !== "");
    const twice = fields.find((row, i) => fields.findIndex((other) => other.name === row.name) !== i);
    setError(twice ? t("streams.repeated", { name: twice.name }) : null);
    const form = e.currentTarget as HTMLElement;
    const focusWrong = () =>
      requestAnimationFrame(() => form.querySelector<HTMLElement>('[aria-invalid="true"]')?.focus());
    if (bad || twice) {
      focusWrong();
      return;
    }
    setSaving(true);
    try {
      // saving replaces what is there, and the list can be old
      if (stream === null && (await isTaken(id))) {
        setNameError(t("streams.name.taken"));
        setSaving(false);
        focusWrong();
        return;
      }
      await api.put(pathOf(id), {
        description: description.trim(),
        fields: Object.fromEntries(fields.map((row) => [row.name, row.type])),
      });
      onSaved();
    } catch (cause) {
      setError(errorText(t, cause as ApiError));
      setSaving(false);
    }
  }

  return (
    <Dialog
      title={stream ? t("streams.editTitle", { name: stream.name }) : t("streams.add")}
      onClose={onClose}
      wide
    >
      <form className="stack" noValidate onSubmit={(e) => void save(e)}>
        {!stream && (
          <TextField
            label={t("streams.name")}
            hint={t("streams.name.hint")}
            error={nameError}
            spellCheck={false}
            maxLength={64}
            value={name}
            onChange={(e) => setName(e.target.value)}
          />
        )}
        <TextField
          label={t("streams.description")}
          maxLength={1000}
          value={description}
          onChange={(e) => setDescription(e.target.value)}
        />
        <fieldset className="form-rows">
          <legend>{t("streams.fields")}</legend>
          {rows.map((row, i) => (
            <div className="form-row" key={row.key}>
              <input
                type="text"
                aria-label={t("streams.field", { n: i + 1 })}
                placeholder={t("condition.field.example")}
                spellCheck={false}
                maxLength={128}
                value={row.name}
                onChange={(e) => change(row.key, { name: e.target.value })}
              />
              <select
                aria-label={t("streams.fieldType", { n: i + 1 })}
                value={row.type}
                onChange={(e) => change(row.key, { type: e.target.value as FieldType })}
              >
                {TYPES.map((type) => (
                  <option key={type} value={type}>
                    {t(typeText(type))}
                  </option>
                ))}
              </select>
              <IconButton
                icon="trash"
                label={t("streams.removeField", { n: i + 1 })}
                onClick={() => setRows((now) => now.filter(({ key }) => key !== row.key))}
              />
            </div>
          ))}
          <Button variant="ghost" icon="plus" onClick={() => setRows((now) => [...now, newRow()])}>
            {t("streams.addField")}
          </Button>
        </fieldset>
        {error && <Notice tone="danger">{error}</Notice>}
        <div className="row end">
          <Button onClick={onClose}>{t("action.cancel")}</Button>
          <Button type="submit" variant="primary" icon="check" busy={saving}>
            {t("streams.save")}
          </Button>
        </div>
      </form>
    </Dialog>
  );
}

export function Streams() {
  const t = useT();
  const { data, error, loading, reload } = useLoad<Schema<"StreamListOut">>("/v2/streams");
  const [form, setForm] = useState<{ stream: Stream | null } | null>(null);
  const [asking, setAsking] = useState<string | null>(null);
  const [failed, setFailed] = useState<ApiError | null>(null);
  const write = useCan("write");
  const streams = data?.streams ?? [];

  async function remove(name: string) {
    setAsking(null);
    setFailed(null);
    try {
      await api.del(pathOf(name));
    } catch (cause) {
      if ((cause as ApiError).code !== "stream_not_found") setFailed(cause as ApiError);
    }
    reload();
  }

  return (
    <Card
      title={t("streams.title")}
      actions={
        data &&
        write && (
          <Button icon="plus" onClick={() => setForm({ stream: null })}>
            {t("streams.add")}
          </Button>
        )
      }
    >
      <p className="muted">{t("streams.intro")}</p>
      <LoadError error={error} retry={reload} />
      {failed && <Notice tone="danger">{errorText(t, failed)}</Notice>}
      {!data && loading && <Loading />}
      {data && streams.length === 0 && <p>{t("streams.empty")}</p>}
      {streams.length > 0 && (
        <ul className="list plain">
          {streams.map((stream) => {
            const fields = Object.entries(stream.fields);
            return (
              <li key={stream.name}>
                <div className="list-main">
                  <p>
                    <strong>{stream.name}</strong>
                  </p>
                  {stream.description && <p>{stream.description}</p>}
                  <p className="row tight">
                    {fields.length === 0 && <span className="muted small">{t("streams.noFields")}</span>}
                    {fields.map(([field, type]) => (
                      <span className="tag" key={field}>
                        {field} <span className="muted">{t(typeText(type))}</span>
                      </span>
                    ))}
                  </p>
                </div>
                {write && (
                  <div className="list-actions">
                    <IconButton
                      icon="edit"
                      label={t("streams.edit", { name: stream.name })}
                      onClick={() => setForm({ stream })}
                    />
                    <IconButton
                      icon="trash"
                      label={t("streams.delete", { name: stream.name })}
                      onClick={() => setAsking(stream.name)}
                    />
                  </div>
                )}
              </li>
            );
          })}
        </ul>
      )}
      {form && (
        <StreamForm
          stream={form.stream}
          onClose={() => setForm(null)}
          onSaved={() => {
            setForm(null);
            setFailed(null);
            reload();
          }}
        />
      )}
      {asking !== null && (
        <ConfirmDialog
          title={t("delete.title", { name: asking })}
          confirm={t("delete.confirm")}
          onConfirm={() => void remove(asking)}
          onCancel={() => setAsking(null)}
        >
          <p>{t("delete.stream")}</p>
        </ConfirmDialog>
      )}
    </Card>
  );
}
