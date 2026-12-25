import { useCallback, useEffect, useState } from "react";
import { useLang } from "../i18n";
import { useSession } from "../state/session";
import { api, ApiError } from "./client";

export interface Loaded<T> {
  /** The last data for this path, also while it loads again and after an error. */
  data: T | undefined;
  error: ApiError | null;
  loading: boolean;
  reload(): void;
}

/** GET a path (`null`: nothing yet). It loads again in another language, with a new token, when a server that did not
 * answer is back, and when a refused token works again. */
export function useLoad<T>(path: string | null): Loaded<T> {
  const { version, online, access } = useSession();
  const lang = useLang(); // some answers have messages
  const [round, setRound] = useState(0);
  const [state, setState] = useState<{
    path: string | null;
    data?: T;
    error: ApiError | null;
    loading: boolean;
  }>({ path, error: null, loading: path !== null });

  useEffect(() => {
    if (path === null) return;
    const abort = new AbortController();
    setState((s) => (s.path === path ? { ...s, loading: true } : { path, error: null, loading: true }));
    api.get<T>(path, { signal: abort.signal }).then(
      (data) => {
        if (!abort.signal.aborted) setState({ path, data, error: null, loading: false });
      },
      (cause: unknown) => {
        if (abort.signal.aborted) return;
        const error = cause instanceof ApiError ? cause : new ApiError(0, "unknown", String(cause));
        setState((s) => ({ ...s, error, loading: false }));
      },
    );
    return () => abort.abort();
  }, [path, version, round, lang]);

  const reload = useCallback(() => setRound((n) => n + 1), []);
  // An error that the session has got over since. No loop: such an error sets the session back
  // first, so it takes the success of another request to get here again.
  const over =
    (state.error?.code === "network" && online) ||
    (state.error?.status === 401 && access === "granted");
  useEffect(() => {
    if (over) reload();
  }, [over, state.error, reload]); // also for a second such error in a row

  const current = state.path === path;
  return {
    data: current ? state.data : undefined,
    error: current ? state.error : null,
    loading: current ? state.loading : path !== null,
    reload,
  };
}
