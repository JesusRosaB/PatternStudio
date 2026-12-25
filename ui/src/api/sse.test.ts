import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { session } from "../state/session";
import { json, refused, stubServer, type Reply } from "../test-server";
import { sseParser, streamAlerts, type StreamState } from "./sse";

const TEXT =
  ': keepalive\n\nid: 7\nevent: alert\ndata: {"seq": 7}\n\n: keepalive\n\n' +
  'event: gap\ndata: {"oldest_seq": 9}\n\nid: 9\nevent: alert\ndata: a\ndata:b\n\n';
const EVENTS = [
  { event: "alert", data: '{"seq": 7}', id: "7" },
  { event: "gap", data: '{"oldest_seq": 9}', id: "7" },
  { event: "alert", data: "a\nb", id: "9" },
];

test.each(["\n", "\r\n", "\r"])("events split anywhere, with line ends %j", (end) => {
  const text = TEXT.replaceAll("\n", end);
  for (let size = 1; size <= text.length; size++) {
    const parse = sseParser();
    const events = [];
    for (let i = 0; i < text.length; i += size) events.push(...parse(text.slice(i, i + size)));
    // a last "\r" waits for a possible "\n"
    events.push(...parse(end === "\r" ? ":" : ""));
    expect(events).toEqual(EVENTS);
  }
});

test("an event that was cut off is not reported", () => {
  expect(sseParser()('id: 1\ndata: {"a"')).toEqual([]);
});

const encoder = new TextEncoder();
const alert = (seq: number) => `id: ${seq}\nevent: alert\ndata: {"seq": ${seq}}\n\n`;

function stream(chunks: (string | Uint8Array)[], end = true): Response {
  const body = new ReadableStream<Uint8Array>({
    start(c) {
      for (const x of chunks) c.enqueue(typeof x === "string" ? encoder.encode(x) : x);
      if (end) c.close();
    },
  });
  return new Response(body, { headers: { "Content-Type": "text/event-stream; charset=utf-8" } });
}

let stop: () => void = () => {};
function follow(answer: (count: number) => Reply, options = {}) {
  const alerts: unknown[] = [];
  const states: StreamState[] = [];
  const onGap = vi.fn();
  const calls = stubServer((_, count) => answer(count));
  stop = streamAlerts({
    onAlert: (a) => alerts.push(a),
    onState: (s) => states.push(s),
    onGap,
    ...options,
  });
  return { calls, alerts, states, onGap };
}

beforeEach(() => {
  vi.useFakeTimers();
  sessionStorage.clear();
  session.reset();
});
afterEach(() => {
  stop();
  vi.useRealTimers();
});
const pass = (ms: number) => vi.advanceTimersByTimeAsync(ms);

test("sends the token as a header and the rule in the query", async () => {
  session.accept("s3cret");
  const { calls, states } = follow(() => stream([], false), { ruleId: "a:b", after: 5 });
  await pass(0);
  expect(calls[0]!.path).toBe("/v2/alerts/stream?rule_id=a%3Ab");
  expect(calls[0]!.headers.get("Authorization")).toBe("Bearer s3cret");
  expect(calls[0]!.headers.get("Last-Event-ID")).toBe("5");
  expect(states).toEqual(["open"]);
});

test("a character split over two chunks, and digits above 2^53", async () => {
  const bytes = encoder.encode('id: 1\nevent: alert\ndata: {"é":12345678901234567890}\n\n');
  const cut = bytes.indexOf(0xc3) + 1;
  const { alerts } = follow(() => stream([bytes.slice(0, cut), bytes.slice(cut)], false));
  await pass(0);
  expect(String((alerts[0] as Record<string, unknown>)["é"])).toBe("12345678901234567890");
});

test("reconnects with the id of the last alert", async () => {
  const { calls, alerts, states } = follow((n) =>
    n === 1 ? stream([alert(1), alert(2), "event: dropped\ndata: {}\n\n"]) : stream([alert(3)], false),
  );
  await pass(0);
  expect(states).toEqual(["open", "retrying"]);
  await pass(1000);
  expect(calls.map((c) => c.headers.get("Last-Event-ID"))).toEqual([null, "2"]);
  expect(alerts).toEqual([{ seq: 1 }, { seq: 2 }, { seq: 3 }]);
  expect(states).toEqual(["open", "retrying", "open"]);
});

test("after a restart of the server, the old id is not used again", async () => {
  const gap = 'event: gap\ndata: {"oldest_seq": 1}\n\n';
  const { calls, onGap } = follow((n) => (n === 1 ? stream([gap]) : stream([], false)), {
    after: 100,
  });
  await pass(1000);
  expect(onGap).toHaveBeenCalledOnce();
  expect(calls.map((c) => c.headers.get("Last-Event-ID"))).toEqual(["100", "0"]);
});

test("the back-off grows to 30 s and starts again after data arrived", async () => {
  const times: number[] = [];
  const start = Date.now();
  follow((n) => {
    times.push((Date.now() - start) / 1000);
    return n === 9 ? stream([": keepalive\n\n"]) : new TypeError("failed");
  });
  await pass(200_000);
  const waits = times.slice(1).map((t, i) => t - times[i]!);
  expect(waits.slice(0, 10)).toEqual([1, 2, 4, 8, 16, 30, 30, 30, 1, 2]);
});

test("waits as long as the server asks, at most 30 s", async () => {
  for (const [asked, wait] of [
    ["5", 5000],
    ["900", 30_000],
  ] as const) {
    const { calls } = follow(
      () => new Response("{}", { status: 503, headers: { "Retry-After": asked } }),
    );
    await pass(wait - 1);
    expect(calls).toHaveLength(1);
    await pass(1);
    expect(calls).toHaveLength(2);
    stop();
  }
});

test("a page that is not a stream is not read as one", async () => {
  const { states } = follow(() => json("<h1>log in</h1>"));
  await pass(0);
  expect(states).toEqual(["retrying"]);
});

test("a silent connection is replaced", async () => {
  const { calls } = follow(() => stream([alert(4)], false));
  await pass(89_000);
  expect(calls).toHaveLength(1);
  await pass(1000);
  expect(calls[0]!.signal!.aborted).toBe(true);
});

test("stops on 401 and asks for a token", async () => {
  const { calls, states } = follow(refused);
  await pass(600_000);
  expect(calls).toHaveLength(1);
  expect(states).toEqual(["denied"]);
  expect(session.get().prompt).toBe(true);
});

test("after stop nothing is reported or requested", async () => {
  const { calls, states } = follow(() => new TypeError("failed"));
  await pass(0);
  stop();
  await pass(600_000);
  expect(calls).toHaveLength(1);
  expect(states).toEqual(["retrying"]);
  expect(vi.getTimerCount()).toBe(0);
});
