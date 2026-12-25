/** What the server says about the rule being edited: problems, warnings and what it means. */
import { useEffect, useState } from "react";
import { api, ApiError, type Schema } from "../api/client";
import type { Lang } from "../i18n";
import { useSession } from "../state/session";

const DELAY_MS = 500;

export interface Check {
  /** The last answer. It can be about an older version of the rule: see `current`. */
  result: Schema<"ValidateOut"> | null;
  explanation: Schema<"ExplainOut"> | null;
  /** Why there is no answer. */
  error: ApiError | null;
  /** Whether `result` or `error` is about the rule as it is now. */
  current: boolean;
  again(): void;
}

/** Validates `value` when it has not changed for half a second. `null`: nothing to validate. */
export function useCheck(value: unknown, lang: Lang): Check {
  const { online, access, version } = useSession();
  const [round, setRound] = useState(0);
  const [state, setState] = useState<Omit<Check, "current" | "again"> & { about: unknown }>({
    result: null,
    explanation: null,
    error: null,
    about: undefined,
  });
  const again = () => setRound((n) => n + 1);

  useEffect(() => {
    if (value === null) return;
    const abort = new AbortController();
    const { signal } = abort;
    async function run() {
      try {
        const result = await api.post<Schema<"ValidateOut">>("/v2/rules/validate", value, { signal });
        const explanation = result.valid
          ? await api.post<Schema<"ExplainOut">>("/v2/explain", { rule: value, lang }, { signal })
          : null;
        if (!signal.aborted) setState({ result, explanation, error: null, about: value });
      } catch (cause) {
        if (signal.aborted) return;
        const error = cause instanceof ApiError ? cause : new ApiError(0, "unknown", String(cause));
        setState((s) => ({ ...s, error, about: value }));
      }
    }
    const timer = setTimeout(() => void run(), DELAY_MS);
    return () => {
      clearTimeout(timer);
      abort.abort();
    };
  }, [value, lang, version, round]);

  // an error that the session has got over since, as in `useLoad`
  const { error } = state;
  const over =
    (error?.code === "network" && online) || (error?.status === 401 && access === "granted");
  useEffect(() => {
    if (over) again();
  }, [over, error]);

  return { ...state, current: value !== null && state.about === value, again };
}
