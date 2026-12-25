import { currentLang } from "../i18n";
import { session } from "../state/session";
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

async function send<T>(
  method: string,
  path: string,
  body: unknown,
  { signal }: RequestOptions = {},
  candidate?: string,
): Promise<T> {
  const token = candidate ?? session.get().token;
  const headers: Record<string, string> = {
    Accept: "application/json",
    "Accept-Language": currentLang(),
    ...authHeaders(token),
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

  let parsed: unknown;
  let readable = true;
  try {
    parsed = text === "" ? undefined : parseJson(text);
  } catch {
    readable = false;
  }
  if (!response.ok) {
    if (response.status === 401 && candidate === undefined) session.denied(token);
    throw toError(response.status, response.statusText, parsed);
  }
  if (!readable) {
    throw new ApiError(response.status, "bad_response", "the answer of the server is not JSON");
  }
  // health is open to everyone, so it says nothing about the token
  if (candidate === undefined && path !== "/v2/health") session.granted(token);
  return parsed as T;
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

const PROBE = "/v2/rules?limit=1";

/** Ask for something that needs a token, to learn whether the current one works. The session keeps
 * the answer. */
export async function probe(): Promise<void> {
  try {
    await api.get(PROBE);
  } catch (cause) {
    if ((cause as ApiError).code !== "network") session.checkFailed(); // no effect after a 401
  }
}

/** Try a token and use it if the server takes it; throws an `ApiError` if not. */
export async function connect(token: string): Promise<void> {
  await send("GET", PROBE, undefined, {}, token);
  session.accept(token);
}
