import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { session } from "../state/session";
import { json, refused, stubServer, type Call, type Reply } from "../test-server";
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

test("a frame with only an id is reported, a comment is not", () => {
  expect(sseParser()(": keepalive\n\nid: v1.a.5\n\n: x\n\n")).toEqual([{ event: "", data: "", id: "v1.a.5" }]);
});

test("an event that was cut off is not reported", () => {
  expect(sseParser()('id: 1\ndata: {"a"')).toEqual([]);
});

const encoder = new TextEncoder();
const alert = (seq: number) => `id: ${seq}\nevent: alert\ndata: {"seq": ${seq}}\n\n`;

const bodies: ReadableStreamDefaultController[] = [];

function stream(chunks: (string | Uint8Array)[], end = true): Response {
  const body = new ReadableStream<Uint8Array>({
    start(c) {
      for (const x of chunks) c.enqueue(typeof x === "string" ? encoder.encode(x) : x);
      if (end) c.close();
      else bodies.push(c);
    },
  });
  return new Response(body, { headers: { "Content-Type": "text/event-stream; charset=utf-8" } });
}

let stop: () => void = () => {};
/** `answer` gets the number of the request for the stream; other requests get `other`. */
function follow(
  answer: (count: number) => Reply,
  options = {},
  other: (path: string) => Reply = () => new TypeError("failed"),
) {
  const alerts: unknown[] = [];
  const states: StreamState[] = [];
  const onGap = vi.fn();
  const calls: Call[] = [];
  stubServer((call) => {
    if (!call.path.startsWith("/v2/alerts/stream")) return other(call.path);
    // as a browser does: aborting the request breaks its body
    call.signal!.addEventListener("abort", () => {
      for (const body of bodies.splice(0)) body.error(new DOMException("aborted", "AbortError"));
    });
    return answer(calls.push(call));
  });
  stop = streamAlerts({
    after: "0",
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
  const { calls, states } = follow(() => stream([], false), { ruleId: "a:b", after: "5" });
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
  expect(calls.map((c) => c.headers.get("Last-Event-ID"))).toEqual(["0", "2"]);
  expect(alerts).toEqual([{ seq: 1 }, { seq: 2 }, { seq: 3 }]);
  expect(states).toEqual(["open", "retrying", "open"]);
});

const CURSOR = "v1.cQ9H6A9px00.120-88-301";

test("a cursor is sent as it is, as text", async () => {
  const { calls } = follow(() => stream([], false), { after: CURSOR });
  await pass(0);
  expect(calls[0]!.headers.get("Last-Event-ID")).toBe(CURSOR);
});

test("a frame with only an id moves the position", async () => {
  const { calls, alerts } = follow((n) =>
    n === 1 ? stream([`id: ${CURSOR}\n\n`]) : stream([], false),
  );
  await pass(1000);
  expect(alerts).toEqual([]);
  expect(calls.map((c) => c.headers.get("Last-Event-ID"))).toEqual(["0", CURSOR]);
});

test("cursors of alerts move the position", async () => {
  const frame = (id: string, n: number) => `id: ${id}\nevent: alert\ndata: {"match_id": "m${n}"}\n\n`;
  const { calls, alerts } = follow((n) =>
    n === 1 ? stream([frame("v1.a.1-0", 1), frame("v1.a.1-1", 2)]) : stream([], false),
  );
  await pass(1000);
  expect(alerts).toEqual([{ match_id: "m1" }, { match_id: "m2" }]);
  expect(calls[1]!.headers.get("Last-Event-ID")).toBe("v1.a.1-1");
});

test("a gap with a cursor goes on from that cursor", async () => {
  // the frame with the id that follows the gap may be lost with the connection
  const gap = 'event: gap\ndata: {"cursor": "v1.new.0-0"}\n\n';
  const { calls, onGap } = follow((n) => (n === 1 ? stream([gap]) : stream([], false)), {
    after: CURSOR,
  });
  await pass(1000);
  expect(onGap).toHaveBeenCalledOnce();
  expect(calls.map((c) => c.headers.get("Last-Event-ID"))).toEqual([CURSOR, "v1.new.0-0"]);
});

test("after a restart of the server, the old id is not used again", async () => {
  const gap = 'event: gap\ndata: {"oldest_seq": 1}\n\n';
  const { calls, onGap } = follow((n) => (n === 1 ? stream([gap]) : stream([], false)), {
    after: "100",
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
    // the second frame of a connection shows that it worked
    return n === 9 ? stream([": open\n\n: keepalive\n\n: keepalive\n\n"]) : new TypeError("failed");
  });
  await pass(200_000);
  const waits = times.slice(1).map((t, i) => t - times[i]!);
  expect(waits.slice(0, 10)).toEqual([1, 2, 4, 8, 16, 30, 30, 30, 1, 2]);
});

test("the comment that opens a stream does not restart the back-off", async () => {
  const times: number[] = [];
  const start = Date.now();
  follow(() => {
    times.push((Date.now() - start) / 1000);
    return stream([": open\n\n"]); // and the connection ends at once
  });
  await pass(31_000);
  expect(times).toEqual([0, 1, 3, 7, 15, 31]);
});

test("an id frame that repeats the position at the opening does not restart the back-off", async () => {
  // a proxy that ends each stream right after its first bytes
  const times: number[] = [];
  const start = Date.now();
  follow(() => {
    times.push((Date.now() - start) / 1000);
    return stream([`: open\n\nid: ${CURSOR}\n\n`]);
  }, { after: CURSOR });
  await pass(8_000);
  expect(times).toEqual([0, 1, 3, 7]);
});

test("an id frame that moves the position restarts the back-off", async () => {
  const times: number[] = [];
  const start = Date.now();
  follow((n) => {
    times.push((Date.now() - start) / 1000);
    return stream([`: open\n\nid: v1.a.${n}\n\n`]);
  }, { after: "v1.a.0" });
  await pass(4_000);
  expect(times).toEqual([0, 1, 2, 3, 4]);
});

test("an id that fetch cannot send is dropped: new alerts only, and a gap", async () => {
  const log = vi.spyOn(console, "error").mockImplementation(() => {});
  const { calls, alerts, onGap } = follow((n) =>
    n === 1 ? stream([`id: v1.\u20ac\nevent: alert\ndata: {"match_id": "m1"}\n\n`]) : stream([], false),
  );
  await pass(1000);
  expect(alerts).toEqual([{ match_id: "m1" }]);
  expect(onGap).toHaveBeenCalledOnce();
  expect(calls).toHaveLength(2);
  expect(calls[1]!.headers.has("Last-Event-ID")).toBe(false);
  expect(log).not.toHaveBeenCalled();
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

test("a silent connection is replaced, each time after a longer silence", async () => {
  // the heartbeat of the server has no upper limit
  const { calls, states } = follow(() => stream([alert(4)], false));
  await pass(89_000);
  expect(calls).toHaveLength(1);
  await pass(1000);
  expect(calls[0]!.signal!.aborted).toBe(true);
  await pass(1000);
  expect(calls).toHaveLength(2);
  await pass(179_000);
  expect(calls).toHaveLength(2);
  await pass(2000);
  expect(calls).toHaveLength(3);
  expect(calls[2]!.headers.get("Last-Event-ID")).toBe("4");
  expect(states.at(-1)).toBe("open");
});

test("an alert that cannot be read or shown does not end the stream", async () => {
  const log = vi.spyOn(console, "error").mockImplementation(() => {});
  const seen: number[] = [];
  const bad = "id: 2\nevent: alert\ndata: {nope\n\n";
  const badGap = 'event: gap\ndata: {"oldest_seq": "x"}\n\n';
  const gap = 'event: gap\ndata: {"oldest_seq": 4}\n\n';
  const { calls, states } = follow(
    (n) =>
      n === 1 ? stream([alert(1) + bad + badGap + alert(3) + gap, alert(4)]) : stream([], false),
    {
      onAlert: ({ seq }: { seq: number }) => {
        seen.push(seq);
        if (seq === 1) throw new Error("page");
      },
      onGap: () => {
        throw new Error("page");
      },
    },
  );
  await pass(1000);
  expect(seen).toEqual([1, 3, 4]);
  expect(calls[1]!.headers.get("Last-Event-ID")).toBe("4");
  expect(states).toEqual(["open", "retrying", "open"]);
  expect(log).toHaveBeenCalledTimes(4);
});

test("a failing onState does not end the stream", async () => {
  vi.spyOn(console, "error").mockImplementation(() => {});
  const { alerts } = follow(() => stream([alert(1)], false), {
    onState: () => {
      throw new Error("page");
    },
  });
  await pass(0);
  expect(alerts).toEqual([{ seq: 1 }]);
});

test("goes on by itself when the refused token works again", async () => {
  session.accept("t");
  const { calls, states } = follow((n) => (n === 1 ? refused() : stream([], false)));
  await pass(60_000);
  expect(calls).toHaveLength(1);
  session.granted("t"); // another request was accepted
  await pass(0);
  expect(calls).toHaveLength(2);
  expect(states).toEqual(["denied", "open"]);
  expect(session.get().prompt).toBe(false);
});

test("changes to a new token at once, and keeps its place", async () => {
  session.accept("old");
  const { calls } = follow(() => stream([alert(7)], false));
  await pass(0);
  session.accept("new");
  await pass(0);
  expect(calls[0]!.signal!.aborted).toBe(true);
  expect(calls).toHaveLength(2);
  expect(calls[1]!.headers.get("Authorization")).toBe("Bearer new");
  expect(calls[1]!.headers.get("Last-Event-ID")).toBe("7");
});

test("a server that is gone shows in the session, and the stream is back with it", async () => {
  let up = false;
  const { calls } = follow(
    () => (up ? stream([], false) : new TypeError("failed")),
    {},
    () => (up ? json({}) : new TypeError("failed")),
  );
  await pass(20_000);
  expect(session.get().online).toBe(false);
  const count = calls.length;
  up = true;
  session.online(true); // the check of the shell
  await pass(0);
  expect(calls).toHaveLength(count + 1);
});

test("a stream that alone fails does not count as a server that is gone", async () => {
  follow(() => new TypeError("failed"), {}, () => json({}));
  await pass(5000);
  expect(session.get().online).toBe(true);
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
