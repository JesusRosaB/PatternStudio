import { useState, type FormEvent } from "react";
import { ApiError, connect } from "./api/client";
import { errorText, useT } from "./i18n";
import { session } from "./state/session";
import { Button, Dialog, TextField } from "./ui";

export function TokenDialog() {
  const t = useT();
  const [token, setToken] = useState("");
  const [shown, setShown] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function submit(e: FormEvent) {
    e.preventDefault();
    if (busy) return;
    const value = token.trim();
    if (value === "") return setError(t("token.empty"));
    // a header can carry nothing else, and the server never takes a token with a space
    if (!/^[\x21-\x7e\xa1-\xff]+$/.test(value)) return setError(t("token.characters"));
    setBusy(true);
    setError(null);
    try {
      await connect(value); // which also closes this dialog
    } catch (cause) {
      const failure = cause as ApiError;
      setError(failure.status === 401 ? t("token.refused") : errorText(t, failure));
      setBusy(false);
    }
  }

  return (
    <Dialog title={t("token.title")} onClose={session.closePrompt}>
      <form className="stack" onSubmit={submit} noValidate>
        <p>{t("token.intro")}</p>
        <TextField
          label={t("token.label")}
          hint={t("token.hint")}
          error={error}
          type={shown ? "text" : "password"}
          value={token}
          onChange={(e) => setToken(e.target.value)}
          autoComplete="off"
          autoCapitalize="none"
          spellCheck={false}
        />
        <label className="check">
          <input type="checkbox" checked={shown} onChange={(e) => setShown(e.target.checked)} />
          {t("token.show")}
        </label>
        <p className="muted small">{t("token.where")}</p>
        <div className="row end">
          <Button variant="ghost" onClick={session.closePrompt}>
            {t("action.cancel")}
          </Button>
          <Button variant="primary" type="submit" busy={busy}>
            {t("action.connect")}
          </Button>
        </div>
      </form>
    </Dialog>
  );
}
