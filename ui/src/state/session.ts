/** The API token and what the server said about it. The token never leaves this tab. */
import type { components } from "../api/types";
import { createStore, readStorage, useStore, writeStorage } from "./store";

const KEY = "ps.token";

/** What a token may do (`GET /v2/whoami`); `admin` implies every other scope. */
export type Scope = components["schemas"]["WhoamiOut"]["scopes"][number];

export interface Session {
  readonly token: string | null;
  /** Grows with every new token: data and streams of the old one are to be loaded again. */
  readonly version: number;
  /** "failed": the check of the token got an error that says nothing about the token. */
  readonly access: "unknown" | "granted" | "denied" | "failed";
  /** False while the server does not answer. */
  readonly online: boolean;
  /** Whether the token dialog is open. */
  readonly prompt: boolean;
  /** A read of rules, streams or webhooks was answered by an instance that could not confirm its
   * state with Kafka (`PatternStudio-Stale`), lately: see `STALE_HOLD_MS` of the client. */
  readonly stale: boolean;
  /** The scopes of the token, as the server named them; `null` while unknown. The console hides
   * what the token cannot do; the server refuses it anyway (403). */
  readonly scopes: readonly Scope[] | null;
}

/** Whether `scopes` allow what needs `scope`. Unknown scopes allow everything: the server decides. */
export function allows(scopes: readonly Scope[] | null, scope: Scope): boolean {
  return scopes === null || scopes.includes(scope) || scopes.includes("admin");
}

function initial(): Session {
  const token = readStorage("sessionStorage", KEY);
  return { token, version: 0, access: "unknown", online: true, prompt: false, stale: false, scopes: null };
}

const store = createStore<Session>(initial());

function update(change: Partial<Session>): void {
  const now = store.get();
  const changed = (Object.keys(change) as (keyof Session)[]).some((k) => now[k] !== change[k]);
  if (changed) store.set({ ...now, ...change });
}

export const session = {
  get: store.get,
  subscribe: store.subscribe,

  /** Use a token that the server has accepted, with its scopes if they are known. */
  accept(token: string, scopes: readonly Scope[] | null = null): void {
    writeStorage("sessionStorage", KEY, token);
    const version = store.get().version + 1;
    update({ token, version, access: "granted", online: true, prompt: false, scopes });
  },
  /** The scopes of `token`, if it is still the one in use. */
  scopes(token: string | null, scopes: readonly Scope[] | null): void {
    if (token === store.get().token) update({ scopes });
  },
  /** Without a token the server refuses, unless it needs none; the user knows, so no dialog. */
  forget(): void {
    writeStorage("sessionStorage", KEY, null);
    update({ token: null, version: store.get().version + 1, access: "denied", prompt: false, scopes: null });
  },
  openPrompt: () => update({ prompt: true }),
  closePrompt: () => update({ prompt: false }),

  /** A 401 for `token`. It opens the dialog once: not again after the user closed it, and not for
   * a late answer about an older token. */
  denied(token: string | null): void {
    const now = store.get();
    if (token === now.token && now.access !== "denied") update({ access: "denied", prompt: true });
  },
  granted(token: string | null): void {
    const now = store.get();
    if (token !== now.token) return;
    // the dialog closes only if it asked for this; the user may have opened it to change the token
    update({ access: "granted", prompt: now.prompt && now.access !== "denied" });
  },
  checkFailed(): void {
    if (store.get().access === "unknown") update({ access: "failed" });
  },
  online: (online: boolean) => update({ online }),
  stale: (stale: boolean) => update({ stale }),

  /** For tests: start as a new tab does. */
  reset: () => store.set(initial()),
};

export function useSession(): Session {
  return useStore(store);
}

/** Whether the token may do what needs `scope` (see `allows`). */
export function useCan(scope: Scope): boolean {
  return allows(useStore(store).scopes, scope);
}
