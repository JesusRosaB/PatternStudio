import { beforeEach, expect, test } from "vitest";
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
