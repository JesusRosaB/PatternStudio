import type { ApiError } from "../api/client";
import { type Area, errorText, useT } from "../i18n";
import { Button, Notice } from "../ui";

/** Why something could not be loaded. Nothing if the server is gone or refuses the token: the shell
 * says so, and `useLoad` loads again when that is over. */
export function LoadError({ error, retry, area }: { error: ApiError | null; retry(): void; area?: Area }) {
  const t = useT();
  if (!error || error.code === "network" || error.status === 401) return null;
  return (
    <Notice tone="danger" actions={<Button onClick={retry}>{t("action.retry")}</Button>}>
      {errorText(t, error, area)}
    </Notice>
  );
}
