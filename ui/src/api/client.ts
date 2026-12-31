import { currentLang } from "../i18n";
import { session, type Scope } from "../state/session";
import { readStorage, writeStorage } from "../state/store";
import { parseJson, toJson } from "./json";
import type { components } from "./types";

export { LosslessNumber, isNumeric, parseJson, toJson } from "./json";

/** A body of the API by its name in the OpenAPI document, such as `Schema<"HealthOut">`. */
export type Schema<K extends keyof components["schemas"]> = components["schemas"][K];

/** `status` is 0 and `code` is "network" when the server did not answer. */
export class ApiError extends Error {
  override readonly name = "ApiError";
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly details: unknown = null,
  ) {
    super(message);
  }
}

export interface RequestOptions {
  signal?: AbortSignal;
}

export function authHeaders(token: string | null): Record<string, string> {
  return token === null ? {} : { Authorization: `Bearer ${token}` };
}

function toError(status: number, statusText: string, body: unknown): ApiError {
  const error = (body as { error?: Record<string, unknown> } | null | undefined)?.error;
  if (typeof error?.code === "string" && typeof error.message === "string") {
    return new ApiError(status, error.code, error.message, error.details ?? null);
  }
  // not from the API: a proxy in front of it, for example
  return new ApiError(status, `http_${status}`, statusText || `HTTP ${status}`);
}

const POSITION = "PatternStudio-Config-Position";
const POSITION_KEY = "ps.position";
const MAX_POSITION = 2n ** 63n - 1n;
/** The reads that wait for a position and may answer `PatternStudio-Stale`. */
const CONFIG_READ = /^\/v2\/(rules|streams|webhooks)(\/|\?|$)/;
/** How long to wait before the one more try after `not_caught_up`, at most. */
const MAX_CATCH_UP_WAIT_MS = 2_000;

/** The highest position of the config topic that an answer named, kept for this tab: a read sends
 * it, and an instance that has not read that far waits for it, so that a change is seen at once on
 * any instance. Never lowered, but dropped when no instance reaches it (see `send`). */
const position = {
  get: () => readStorage("sessionStorage", POSITION_KEY),
  note(value: string | null): void {
    if (value === null || !/^\d{1,19}$/.test(value) || BigInt(value) > MAX_POSITION) return;
    const now = position.get();
    if (now === null || BigInt(value) > BigInt(now)) writeStorage("sessionStorage", POSITION_KEY, value);
  },
  drop(sent: string): void {
    if (position.get() === sent) writeStorage("sessionStorage", POSITION_KEY, null);
  },
};

/** After a stale answer, fresh ones clear the notice only after this long: behind one address a
 * stale and a fresh instance can answer in turn, and the notice would come and go. */
export const STALE_HOLD_MS = 10_000;
let staleAt = -Infinity;

function noteStale(stale: boolean): void {
  if (stale) staleAt = Date.now();
  if (stale || Date.now() - staleAt >= STALE_HOLD_MS) session.stale(stale);
}

function wait(ms: number, signal: AbortSignal | undefined): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener("abort", done);
    if (signal?.aborted) done(); // its event has fired already
  });
}

async function send<T>(
  method: string,
  path: string,
  body: unknown,
  { signal }: RequestOptions = {},
  candidate?: string,
): Promise<T> {
  const token = candidate ?? session.get().token;
  const configRead = method === "GET" && CONFIG_READ.test(path);
  for (let tries = 1; ; tries++) {
    const sent = position.get();
    const headers: Record<string, string> = {
      Accept: "application/json",
      "Accept-Language": currentLang(),
      ...authHeaders(token),
      ...(sent === null ? {} : { [POSITION]: sent }),
    };
    const init: RequestInit = { method, headers, cache: "no-store", signal: signal ?? null };
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
      init.body = toJson(body);
    }

    let response: Response;
    let text: string;
    try {
      response = await fetch(path, init);
      text = await response.text();
    } catch (cause) {
      if (signal?.aborted) throw cause; // the caller gave up: not an error to show
      session.online(false);
      throw new ApiError(0, "network", "the server does not answer");
    }
    session.online(true);
    position.note(response.headers.get(POSITION));
    if (configRead) noteStale(response.headers.has("PatternStudio-Stale"));

    let parsed: unknown;
    let readable = true;
    try {
      parsed = text === "" ? undefined : parseJson(text);
    } catch {
      readable = false;
    }
    if (!response.ok) {
      if (response.status === 401 && candidate === undefined) session.denied(token);
      const error = toError(response.status, response.statusText, parsed);
      if (error.code === "not_caught_up" && sent !== null) {
        if (tries === 1) {
          // behind a load balancer, the next try can reach an instance that has read further
          const header = response.headers.get("Retry-After");
          const asked = header === null ? NaN : Number(header) * 1000;
          await wait(Number.isFinite(asked) && asked >= 0 ? Math.min(MAX_CATCH_UP_WAIT_MS, asked) : 1000, signal);
          if (signal?.aborted) throw new DOMException("aborted", "AbortError");
          continue;
        }
        // No instance reaches it: the config topic was created again, or this tab knew another
        // deployment. The next request starts without it. Behind one address both tries can also
        // have reached one instance that only lags: then the next read there can show what was
        // there before the change (docs/api.md, "The web console with several instances").
        position.drop(sent);
      }
      throw error;
    }
    if (!readable) {
      throw new ApiError(response.status, "bad_response", "the answer of the server is not JSON");
    }
    // health is open to everyone, so it says nothing about the token
    if (candidate === undefined && path !== "/v2/health") session.granted(token);
    return parsed as T;
  }
}

/** Paths are complete (`/v2/rules`). Every method throws an `ApiError`, or an `AbortError` when
 * its signal was used. */
export const api = {
  get: <T>(path: string, options?: RequestOptions) => send<T>("GET", path, undefined, options),
  post: <T>(path: string, body?: unknown, options?: RequestOptions) =>
    send<T>("POST", path, body, options),
  put: <T>(path: string, body: unknown, options?: RequestOptions) =>
    send<T>("PUT", path, body, options),
  del: (path: string, options?: RequestOptions) => send<void>("DELETE", path, undefined, options),
};

/** Any valid token may ask, whatever its scopes. */
const PROBE = "/v2/whoami";

/** The scopes of an answer of `PROBE`, or `null` if it has none that the console knows. */
function scopesOf(answer: unknown): readonly Scope[] | null {
  const scopes = (answer as { scopes?: unknown } | null | undefined)?.scopes;
  if (!Array.isArray(scopes)) return null;
  return scopes.filter((s): s is Scope => SCOPES.includes(s as Scope));
}
const SCOPES: readonly Scope[] = ["read", "ingest", "write", "metrics", "admin"];

/** Ask who the current token is, to learn whether it works and what it may do. The session keeps
 * the answer. */
export async function probe(): Promise<void> {
  const token = session.get().token;
  try {
    session.scopes(token, scopesOf(await api.get(PROBE)));
  } catch (cause) {
    if ((cause as ApiError).code !== "network") session.checkFailed(); // no effect after a 401
  }
}

/** Try a token and use it if the server takes it; throws an `ApiError` if not. */
export async function connect(token: string): Promise<void> {
  const answer = await send("GET", PROBE, undefined, {}, token);
  session.accept(token, scopesOf(answer));
}
