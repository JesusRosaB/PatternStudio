import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { setLang } from "../i18n";
import { session } from "../state/session";
import { json, refused, stubServer } from "../test-server";
import { api, ApiError, connect } from "./client";

const caught = (promise: Promise<unknown>) =>
  promise.then(
    () => Promise.reject(new Error("no error")),
    (e: unknown) => e as ApiError,
  );

beforeEach(() => {
  sessionStorage.clear();
  session.reset();
});
afterEach(() => {
  vi.useRealTimers();
});

test("sends the bearer header and lossless JSON, and never the token in the URL", async () => {
  session.accept("s3cret");
  const calls = stubServer(() => json('{"n":12345678901234567890}'));
  const body = await api.post<{ n: unknown }>("/v2/rules/validate", { rule: 1 });
  expect(String(body.n)).toBe("12345678901234567890");
  await api.put("/v2/rules/a", body);
  expect(calls.map((c) => [c.method, c.path, c.body])).toEqual([
    ["POST", "/v2/rules/validate", '{"rule":1}'],
    ["PUT", "/v2/rules/a", '{"n":12345678901234567890}'],
  ]);
  expect(calls[0]!.headers.get("Authorization")).toBe("Bearer s3cret");
  expect(calls[0]!.headers.get("Content-Type")).toBe("application/json");
});

test("without a token there is no header", async () => {
  const calls = stubServer(() => json({}));
  await api.get("/v2/rules");
  expect(calls[0]!.headers.has("Authorization")).toBe(false);
});

test("an answer without a body", async () => {
  stubServer(() => new Response(null, { status: 204 }));
  expect(await api.del("/v2/rules/a")).toBeUndefined();
});

test("maps the error body", async () => {
  const details = [{ path: "pattern" }];
  stubServer(() => json({ error: { code: "invalid_rule", message: "bad", details } }, 422));
  const e = await caught(api.get("/v2/rules"));
  expect(e).toBeInstanceOf(ApiError);
  expect(e).toMatchObject({ status: 422, code: "invalid_rule", message: "bad", details });
});

test("an error page of a proxy, an unreadable answer and no answer", async () => {
  stubServer(() => new Response("<h1>x</h1>", { status: 502, statusText: "Bad Gateway" }));
  expect(await caught(api.get("/v2/rules"))).toMatchObject({
    status: 502,
    code: "http_502",
    message: "Bad Gateway",
  });
  stubServer(() => new Response("<h1>x</h1>"));
  expect(await caught(api.get("/v2/rules"))).toMatchObject({ code: "bad_response" });
  expect(session.get().online).toBe(true);
  stubServer(() => new TypeError("failed to fetch"));
  expect(await caught(api.get("/v2/rules"))).toMatchObject({ status: 0, code: "network" });
  expect(session.get().online).toBe(false);
});

test("an aborted request does not count as a server that is gone", async () => {
  const abort = new AbortController();
  stubServer(() => {
    abort.abort();
    return new DOMException("aborted", "AbortError");
  });
  const e = await caught(api.get("/v2/rules", { signal: abort.signal }));
  expect(e.name).toBe("AbortError");
  expect(session.get().online).toBe(true);
});

test("a 401 opens the token prompt once", async () => {
  session.accept("old");
  stubServer(refused);
  await Promise.all([1, 2, 3].map(() => caught(api.get("/v2/rules"))));
  expect(session.get()).toMatchObject({ access: "denied", prompt: true, token: "old" });
  session.closePrompt();
  await caught(api.get("/v2/rules"));
  expect(session.get().prompt).toBe(false);

  // with a new token that later stops working, it opens again
  session.accept("new");
  await caught(api.get("/v2/rules"));
  expect(session.get().prompt).toBe(true);
});

test("a late 401 for an older token is ignored", async () => {
  session.accept("old");
  let answer!: (r: Response) => void;
  stubServer(() => new Promise<Response>((resolve) => (answer = resolve)));
  const late = caught(api.get("/v2/rules"));
  session.accept("new");
  answer(refused());
  await late;
  expect(session.get()).toMatchObject({ access: "granted", prompt: false });
});

test("a token is only kept after the server took it, and only in the session storage", async () => {
  stubServer((c) => (c.headers.get("Authorization") === "Bearer good" ? json({}) : refused()));
  expect(await caught(connect("bad"))).toMatchObject({ status: 401 });
  expect(session.get().token).toBeNull();
  await connect("good");
  expect(sessionStorage.getItem("ps.token")).toBe("good");
  expect(JSON.stringify(localStorage)).not.toContain("good");
  session.forget();
  expect(sessionStorage.length).toBe(0);
});

test("asks for messages in the language of the console", async () => {
  const calls = stubServer(() => json({}));
  setLang("es");
  await api.get("/v2/rules");
  setLang("en");
  await api.get("/v2/rules");
  expect(calls.map((c) => c.headers.get("Accept-Language"))).toEqual(["es", "en"]);
});

const POSITION = "PatternStudio-Config-Position";
const at = (position: string | null, body: object = {}, status = 200) => {
  const response = json(body, status);
  if (position !== null) response.headers.set(POSITION, position);
  return response;
};
const notCaughtUp = () => {
  const response = json({ error: { code: "not_caught_up", message: "not yet", details: null } }, 503);
  response.headers.set("Retry-After", "1");
  return response;
};

test("sends the highest config position that it saw, also after a reload", async () => {
  const answers = [at("5"), at("3"), at("x"), at("99999999999999999999"), at(null), at("7"), at(null)];
  const calls = stubServer(() => answers.shift()!);
  for (let i = 0; i < 7; i++) await api.get("/v2/rules");
  expect(calls.map((c) => c.headers.get(POSITION))).toEqual([null, "5", "5", "5", "5", "5", "7"]);
  session.reset(); // a reload keeps the session storage of the tab
  const later = stubServer(() => json({}));
  await api.get("/v2/streams");
  expect(later[0]!.headers.get(POSITION)).toBe("7");
});

test("a position from a change is sent with the next read", async () => {
  const calls = stubServer((c) => (c.method === "POST" ? at("12", {}, 201) : json({})));
  await api.post("/v2/rules", { id: "a" });
  await api.get("/v2/rules/a");
  expect(calls[1]!.headers.get(POSITION)).toBe("12");
});

test("not_caught_up is tried again once", async () => {
  vi.useFakeTimers();
  stubServer(() => at("4"));
  await api.get("/v2/rules");
  const answers = [notCaughtUp(), json({ rules: [1] })];
  const calls = stubServer(() => answers.shift()!);
  const read = api.get("/v2/rules");
  await vi.advanceTimersByTimeAsync(1000);
  expect(await read).toEqual({ rules: [1] });
  expect(calls).toHaveLength(2);
  expect(calls.map((c) => c.headers.get(POSITION))).toEqual(["4", "4"]);
});

test("a position that the server does not reach is dropped after the second try", async () => {
  vi.useFakeTimers();
  stubServer(() => at("40"));
  await api.get("/v2/rules");
  const calls = stubServer(() => notCaughtUp());
  const read = caught(api.get("/v2/rules"));
  await vi.advanceTimersByTimeAsync(1000);
  expect(await read).toMatchObject({ status: 503, code: "not_caught_up" });
  expect(calls).toHaveLength(2);
  const next = stubServer(() => json({}));
  await api.get("/v2/rules");
  expect(next[0]!.headers.get(POSITION)).toBeNull();
});

test("a stale answer is noted in the session, and fresh ones clear it after a hold", async () => {
  vi.useFakeTimers({ toFake: ["Date"] });
  const stale = (status = 200) => {
    const response = json(status === 200 ? { rules: [] } : { error: { code: "not_found", message: "x" } }, status);
    response.headers.set("PatternStudio-Stale", "42");
    return response;
  };
  stubServer(() => stale());
  await api.get("/v2/rules");
  expect(session.get().stale).toBe(true);
  stubServer(() => json({ status: "ok" }));
  await api.get("/v2/health"); // says nothing about the state of the rules
  expect(session.get().stale).toBe(true);
  // behind one address a fresh instance can answer between two stale ones: no flicker
  vi.advanceTimersByTime(9_000);
  stubServer(() => json({ streams: [] }));
  await api.get("/v2/streams");
  expect(session.get().stale).toBe(true);
  vi.advanceTimersByTime(1_000);
  await api.get("/v2/streams");
  expect(session.get().stale).toBe(false);
  stubServer(() => stale(404));
  await caught(api.get("/v2/webhooks/none"));
  expect(session.get().stale).toBe(true);
});

test("a caller that gives up during the wait before the second try is not kept waiting", async () => {
  vi.useFakeTimers();
  stubServer(() => at("4"));
  await api.get("/v2/rules");
  const abort = new AbortController();
  const calls = stubServer(() => {
    abort.abort(); // while the first answer is on its way
    return notCaughtUp();
  });
  const read = caught(api.get("/v2/rules", { signal: abort.signal }));
  await vi.advanceTimersByTimeAsync(0);
  expect((await read).name).toBe("AbortError");
  expect(calls).toHaveLength(1);
});
