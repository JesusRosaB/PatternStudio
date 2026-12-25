/** A stand-in for `fetch` in tests. */
import { vi } from "vitest";

export interface Call {
  path: string;
  method: string;
  headers: Headers;
  body: string | undefined;
  signal: AbortSignal | null | undefined;
}

export type Reply = Response | Error | DOMException | Promise<Response>;

/** `answer` gets each request; an `Error` stands for a server that does not answer. */
export function stubServer(answer: (call: Call, count: number) => Reply): Call[] {
  const calls: Call[] = [];
  vi.stubGlobal("fetch", async (path: string, init: RequestInit = {}) => {
    const call: Call = {
      path,
      method: init.method ?? "GET",
      headers: new Headers(init.headers),
      body: init.body as string | undefined,
      signal: init.signal,
    };
    calls.push(call);
    const reply = answer(call, calls.length);
    if (reply instanceof Error || reply instanceof DOMException) throw reply;
    return reply;
  });
  return calls;
}

export function json(body: string | object, status = 200): Response {
  return new Response(typeof body === "string" ? body : JSON.stringify(body), { status });
}

export const refused = () =>
  json({ error: { code: "unauthorized", message: "missing or invalid", details: null } }, 401);
