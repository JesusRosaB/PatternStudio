import { type FormEvent, useState } from "react";
import { api, type ApiError, type Schema } from "../api/client";
import { useLoad } from "../api/useLoad";
import { Chips } from "../editor/blocks/inputs";
import { errorText, formatNumber, useLang, useT } from "../i18n";
import { Button, Card, ConfirmDialog, Dialog, IconButton, Loading, Notice, TextField } from "../ui";
import { useCan } from "../state/session";
import { LoadError } from "./LoadError";
import { ALL_RULES, identity } from "./rule-paths";

type Webhook = Schema<"WebhookOut">;
type Created = Schema<"WebhookCreatedOut">;
const PATH = "/v2/webhooks";

interface Header {
  key: number;
  name: string;
  value: string;
}

let keys = 0;

/** The address and the values of the headers are secrets: they exist only in this form, until it
 * closes. So does the signing secret, which the server shows once, after the webhook is added. */
function WebhookForm({ onSaved, onClose }: { onSaved(): void; onClose(): void }) {
  const t = useT();
  const rules = useLoad<Schema<"RuleListOut">>(ALL_RULES);
  const [url, setUrl] = useState("");
  const [description, setDescription] = useState("");
  const [ruleIds, setRuleIds] = useState<string[]>([]);
  const [headers, setHeaders] = useState<Header[]>([]);
  const [urlError, setUrlError] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [secret, setSecret] = useState<string | null>(null);

  const change = (key: number, part: Partial<Header>) =>
    setHeaders((now) => now.map((h) => (h.key === key ? { ...h, ...part } : h)));

  async function save(e: FormEvent) {
    e.preventDefault();
    if (saving) return;
    const badUrl = !/^https?:\/\/[^/\s]/i.test(url.trim());
    const used = headers.map((h) => ({ ...h, name: h.name.trim() })).filter((h) => h.name !== "" || h.value !== "");
    const names = new Set(used.map((h) => h.name.toLowerCase()));
    const badHeader = names.size < used.length || used.some((h) => h.name === "" || h.value === "");
    setUrlError(badUrl);
    setError(badHeader ? t("webhooks.header.incomplete") : null);
    if (badUrl || badHeader) {
      const form = e.currentTarget as HTMLElement;
      requestAnimationFrame(() => form.querySelector<HTMLElement>('[aria-invalid="true"]')?.focus());
      return;
    }
    setSaving(true);
    try {
      const made = await api.post<Created>(PATH, {
        url: url.trim(),
        headers: Object.fromEntries(used.map((h) => [h.name, h.value])),
        rule_ids: ruleIds,
        description: description.trim(),
      });
      setSecret(made.secret);
    } catch (cause) {
      setError(errorText(t, cause as ApiError, "webhooks"));
      setSaving(false);
    }
  }

  if (secret !== null) {
    return (
      <Dialog title={t("webhooks.secret.title")} onClose={onSaved} wide>
        <div className="stack">
          <TextField
            label={t("webhooks.secret")}
            hint={t("webhooks.secret.hint")}
            readOnly
            spellCheck={false}
            value={secret}
            onFocus={(e) => e.currentTarget.select()}
          />
          <div className="row end">
            <Button variant="primary" icon="check" onClick={onSaved}>
              {t("action.close")}
            </Button>
          </div>
        </div>
      </Dialog>
    );
  }

  return (
    <Dialog title={t("webhooks.add")} onClose={onClose} wide>
      <form className="stack" noValidate autoComplete="off" onSubmit={(e) => void save(e)}>
        <TextField
          type="url"
          label={t("webhooks.url")}
          hint={t("webhooks.url.hint")}
          error={urlError && t("webhooks.url.bad")}
          placeholder="https://"
          spellCheck={false}
          maxLength={2048}
          value={url}
          onChange={(e) => setUrl(e.target.value)}
        />
        <TextField
          label={t("webhooks.description")}
          placeholder={t("webhooks.description.example")}
          maxLength={200}
          value={description}
          onChange={(e) => setDescription(e.target.value)}
        />
        <Chips
          label={t("webhooks.rules")}
          hint={t("webhooks.rules.hint")}
          values={ruleIds}
          list="ps-rule-ids"
          onChange={setRuleIds}
        />
        <datalist id="ps-rule-ids">
          {(rules.data?.rules ?? []).map(identity).map(({ id, name }) => (
            <option key={id} value={id}>
              {name}
            </option>
          ))}
        </datalist>
        <fieldset className="form-rows">
          <legend>{t("webhooks.headers")}</legend>
          <p className="field-hint">{t("webhooks.headers.hint")}</p>
          {headers.map((header, i) => (
            <div className="form-row" key={header.key}>
              <input
                type="text"
                aria-label={t("webhooks.header", { n: i + 1 })}
                placeholder="Authorization"
                spellCheck={false}
                maxLength={64}
                value={header.name}
                onChange={(e) => change(header.key, { name: e.target.value })}
              />
              <input
                type="password"
                aria-label={t("webhooks.headerValue", { n: i + 1 })}
                autoComplete="new-password"
                maxLength={1024}
                value={header.value}
                onChange={(e) => change(header.key, { value: e.target.value })}
              />
              <IconButton
                icon="trash"
                label={t("webhooks.removeHeader", { n: i + 1 })}
                onClick={() => setHeaders((now) => now.filter(({ key }) => key !== header.key))}
              />
            </div>
          ))}
          {headers.length < 10 && (
            <Button
              variant="ghost"
              icon="plus"
              onClick={() => setHeaders((now) => [...now, { key: keys++, name: "", value: "" }])}
            >
              {t("webhooks.addHeader")}
            </Button>
          )}
        </fieldset>
        {error && <Notice tone="danger">{error}</Notice>}
        <div className="row end">
          <Button onClick={onClose}>{t("action.cancel")}</Button>
          <Button type="submit" variant="primary" icon="check" busy={saving}>
            {t("webhooks.add")}
          </Button>
        </div>
      </form>
    </Dialog>
  );
}

export function Webhooks() {
  const t = useT();
  const lang = useLang();
  const { data, error, loading, reload } = useLoad<Schema<"WebhooksOut">>(PATH);
  const [adding, setAdding] = useState(false);
  const [asking, setAsking] = useState<Webhook | null>(null);
  const [failed, setFailed] = useState<ApiError | null>(null);
  const write = useCan("write");
  const webhooks = data?.webhooks ?? [];
  const nameOf = (w: Webhook) => w.description || w.url;

  async function remove({ id }: Webhook) {
    setAsking(null);
    setFailed(null);
    try {
      await api.del(`${PATH}/${encodeURIComponent(id)}`);
    } catch (cause) {
      if ((cause as ApiError).code !== "webhook_not_found") setFailed(cause as ApiError);
    }
    reload();
  }

  function stats(found: Webhook["stats"]): string {
    if (!found) return t("webhooks.elsewhere");
    const { sent = 0, queue_depth = 0, ...others } = found;
    const lost = Object.values(others).reduce((sum, n) => sum + n, 0);
    const [a, b, c] = [sent, queue_depth, lost].map((n) => formatNumber(lang, n));
    return t("webhooks.stats", { sent: a!, waiting: b!, lost: c! });
  }

  return (
    <Card
      title={t("webhooks.title")}
      actions={
        data &&
        write && (
          <Button icon="plus" onClick={() => setAdding(true)}>
            {t("webhooks.add")}
          </Button>
        )
      }
    >
      <p className="muted">{t("webhooks.intro")}</p>
      <LoadError error={error} retry={reload} />
      {failed && <Notice tone="danger">{errorText(t, failed)}</Notice>}
      {!data && loading && <Loading />}
      {data && webhooks.length === 0 && <p>{t("webhooks.empty")}</p>}
      {webhooks.length > 0 && (
        <ul className="list plain">
          {webhooks.map((webhook) => (
            <li key={webhook.id}>
              <div className="list-main">
                <p>
                  <strong>{nameOf(webhook)}</strong>
                </p>
                {webhook.description && <p className="muted small">{webhook.url}</p>}
                <p className="small">
                  {webhook.rule_ids.length === 0
                    ? t("webhooks.rules.all")
                    : t("webhooks.rules.some", { rules: webhook.rule_ids.join(", ") })}
                </p>
                {webhook.header_names.length > 0 && (
                  <p className="small">{t("webhooks.sends", { names: webhook.header_names.join(", ") })}</p>
                )}
                {webhook.signed === false && (
                  <p className="small">{t("webhooks.unsigned", { id: webhook.id })}</p>
                )}
                <p className="muted small">{stats(webhook.stats)}</p>
              </div>
              {write && (
                <div className="list-actions">
                  <IconButton
                    icon="trash"
                    label={t("webhooks.delete", { name: nameOf(webhook) })}
                    onClick={() => setAsking(webhook)}
                  />
                </div>
              )}
            </li>
          ))}
        </ul>
      )}
      {adding && (
        <WebhookForm
          onClose={() => setAdding(false)}
          onSaved={() => {
            setAdding(false);
            setFailed(null);
            reload();
          }}
        />
      )}
      {asking && (
        <ConfirmDialog
          title={t("delete.title", { name: nameOf(asking) })}
          confirm={t("delete.confirm")}
          onConfirm={() => void remove(asking)}
          onCancel={() => setAsking(null)}
        >
          <p>{t("delete.webhook")}</p>
        </ConfirmDialog>
      )}
    </Card>
  );
}
