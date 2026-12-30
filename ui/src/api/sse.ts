/** The live alerts. Read with `fetch`, as `EventSource` cannot send the token header. */
import { session } from "../state/session";
import { api, authHeaders } from "./client";
import { parseJson } from "./json";

export interface SseEvent {
  /** "" for a frame with only an id, which moves the position: the stream of a server with a
   * config topic sends one when it opens and in place of heartbeats. */
  event: string;
  data: string;
  /** The last id seen, which an event without one keeps. */
  id: string | null;
}

/** Feed it text in pieces of any size; it returns the events that are complete, and the frames
 * that only set an id. `onComment` gets the text of each comment line, without the colon. */
export function sseParser(onComment?: (text: string) => void): (chunk: string) => SseEvent[] {
  let buffer = "";
  let scanned = 0; // no line break before this position
  let event = "";
  let data: string[] = [];
  let id: string | null = null;
  let idSet = false; // in this frame

  function line(text: string, out: SseEvent[]): void {
    if (text === "") {
      if (data.length > 0) out.push({ event: event || "message", data: data.join("\n"), id });
      else if (idSet) out.push({ event: "", data: "", id });
      event = "";
      data = [];
      idSet = false;
      return;
    }
    const colon = text.indexOf(":");
    if (colon === 0) {
      onComment?.(text.slice(1)); // a comment, such as the heartbeat
      return;
    }
    const field = colon < 0 ? text : text.slice(0, colon);
    const value = colon < 0 ? "" : text.slice(colon + 1).replace(/^ /, "");
    if (field === "event") event = value;
    else if (field === "data") data.push(value);
    else if (field === "id" && !value.includes("\0")) {
      id = value;
      idSet = true;
    }
  }

  return (chunk) => {
    const out: SseEvent[] = [];
    buffer += chunk;
    let start = 0;
    for (let i = scanned; i < buffer.length; i++) {
      const c = buffer[i];
      if (c !== "\n" && c !== "\r") continue;
      if (c === "\r" && i + 1 === buffer.length) {
        scanned = i - start; // its "\n" may come with the next piece
        buffer = buffer.slice(start);
        return out;
      }
      line(buffer.slice(start, i), out);
      if (c === "\r" && buffer[i + 1] === "\n") i++;
      start = i + 1;
    }
    buffer = buffer.slice(start);
    scanned = buffer.length;
    return out;
  };
}

export type StreamState = "open" | "retrying" | "denied";

export interface StreamOptions<A> {
  ruleId?: string;
  /** Start after this alert: `latest_cursor` of `GET /v2/alerts`, sent as it is. Needed, as
   * without a position the alerts of an interruption before the first one would be lost. With a
   * config topic it is a cursor that means the same on every instance, else a number of the one
   * server ("0" for all that it keeps). */
  after: string;
  onAlert(alert: A): void;
  onState(state: StreamState): void;
  /** Alerts between the last one received and the next one are lost: the server restarted, or
   * retention removed them from the alerts topic, or that topic was created again. */
  onGap?(): void;
}

/** The comment that the server sends first, so that `fetch` resolves at once in every browser. It
 * says nothing about how long the connection lasts, so it is not counted as a frame. */
const OPENING = " open";
/** What `fetch` can send as `Last-Event-ID` unchanged: Latin-1 without control characters, and
 * no space at either end (it would be cut off). The cursors of the server are ASCII. */
const SENDABLE = /^(?:[!-~\x80-\xff](?:[ -~\x80-\xff]*[!-~\x80-\xff])?)?$/;
const FIRST_WAIT_MS = 1_000;
const MAX_WAIT_MS = 30_000;
/** A connection that is silent for this long is replaced: after the computer slept it can be dead
 * without an error. The server sends a heartbeat every 15 s, but its setting can be any time, so
 * the limit doubles with each replacement. */
const FIRST_SILENCE_MS = 90_000;
const MAX_SILENCE_MS = 900_000;

/** Wait for `ms`, or less: until `stop`, or until a change of the session makes `wake` true. */
function pause(ms: number, stop: AbortSignal, wake: () => boolean): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      unsubscribe();
      stop.removeEventListener("abort", done);
      resolve();
    };
    const timer = ms === Infinity ? undefined : setTimeout(done, ms);
    const unsubscribe = session.subscribe(() => {
      if (wake()) done();
    });
    stop.addEventListener("abort", done);
    if (stop.aborted || wake()) done();
  });
}

/** Run a callback of the page, or read an event: a failure must not end the stream. */
function guard(action: () => void): void {
  try {
    action();
  } catch (error) {
    console.error("alert stream:", error);
  }
}

async function run<A>(opts: StreamOptions<A>, stop: AbortSignal): Promise<void> {
  const query = opts.ruleId === undefined ? "" : `?rule_id=${encodeURIComponent(opts.ruleId)}`;
  let lastId = opts.after;
  let failures = 0;
  let silenceMs = FIRST_SILENCE_MS;
  let state: StreamState | null = null;
  const report = (next: StreamState) => {
    if (next === state) return;
    state = next;
    guard(() => opts.onState(next));
  };

  /** True when a frame showed that the connection works: then the back-off starts again. */
  let progressed = false;
  /** An id that cannot be sent back is no position: the stream goes on with new alerts. */
  const moveTo = (id: string) => {
    if (SENDABLE.test(id)) {
      lastId = id;
    } else if (lastId !== "") {
      lastId = "";
      guard(() => opts.onGap?.());
    }
  };

  const handle = ({ event, data, id }: SseEvent) => {
    if (event === "alert" || event === "") {
      // an id frame that repeats the position, as at the opening, shows nothing yet
      if (event === "alert" || (id !== null && id !== lastId)) progressed = true;
      if (id !== null) moveTo(id); // first: an alert that fails is not asked for again
      if (event === "alert") opts.onAlert(parseJson(data) as A);
    } else if (event === "gap") {
      progressed = true;
      const { cursor, oldest_seq } = parseJson(data) as { cursor?: unknown; oldest_seq?: unknown };
      if (typeof cursor === "string" && cursor !== "") {
        moveTo(cursor); // with a config topic: go on from there, on any instance
      } else if (Number.isSafeInteger(oldest_seq)) {
        // After a restart the numbers start again at 1: our old id would skip new alerts.
        lastId = String((oldest_seq as number) - 1);
      } else {
        throw new Error("a gap without a position");
      }
      opts.onGap?.();
    }
  };

  while (!stop.aborted) {
    const { token } = session.get();
    const newToken = () => session.get().token !== token;
    const connection = new AbortController();
    const cut = () => connection.abort();
    const cutSilent = () => {
      silenceMs = Math.min(MAX_SILENCE_MS, silenceMs * 2);
      cut();
    };
    stop.addEventListener("abort", cut);
    const unsubscribe = session.subscribe(() => {
      if (newToken()) cut();
    });
    let silence = setTimeout(cutSilent, silenceMs);
    let retryAfterMs = 0;
    let refused = false;
    try {
      const response = await fetch(`/v2/alerts/stream${query}`, {
        // an empty id means none, as in the standard: the stream then starts with new alerts
        headers: {
          Accept: "text/event-stream",
          ...(lastId === "" ? {} : { "Last-Event-ID": lastId }),
          ...authHeaders(token),
        },
        cache: "no-store",
        signal: connection.signal,
      }).catch(() => null);
      if (stop.aborted) return;
      if (response) session.online(true);
      else if (!connection.signal.aborted && session.get().online) {
        // Is the server gone, or only this stream? The client notes the answer in the session.
        void api.get("/v2/health").catch(() => {});
      }
      const type = response?.headers.get("Content-Type") ?? "";
      if (response?.status === 401) {
        refused = true;
        session.denied(token);
      } else if (response?.ok && response.body && type.startsWith("text/event-stream")) {
        report("open");
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        // As in the SDK, the back-off starts again on an alert, a gap or an id that moved, or on
        // any frame after the first one of the connection, such as a heartbeat. A stream that is
        // ended right after its first frame keeps backing off.
        let frames = 0;
        const parse = sseParser((comment) => {
          if (comment !== OPENING && ++frames > 1) failures = 0;
        });
        for (;;) {
          const part = await reader.read().catch(() => null);
          if (stop.aborted) return;
          if (part === null || part.done) break;
          const text = decoder.decode(part.value, { stream: true });
          clearTimeout(silence);
          silence = setTimeout(cutSilent, silenceMs);
          for (const event of parse(text)) {
            progressed = false;
            guard(() => handle(event));
            frames++;
            if (progressed || frames > 1) failures = 0;
            if (stop.aborted) return; // stopped by the callback
          }
        }
      } else {
        retryAfterMs = Number(response?.headers.get("Retry-After") ?? 0) * 1000 || 0;
      }
    } finally {
      clearTimeout(silence);
      unsubscribe();
      stop.removeEventListener("abort", cut);
      cut();
    }
    if (newToken()) continue;
    if (refused) {
      report("denied");
      await pause(Infinity, stop, () => newToken() || session.get().access === "granted");
      continue;
    }
    report("retrying");
    const backOff = FIRST_WAIT_MS * 2 ** Math.min(failures++, 5);
    let { online } = session.get();
    await pause(Math.min(MAX_WAIT_MS, Math.max(backOff, retryAfterMs)), stop, () => {
      const back = !online && session.get().online;
      online = session.get().online;
      return back || newToken();
    });
  }
}

/** Follow the alerts until the returned function is called. It reconnects by itself. After "denied"
 * it makes no request until the session has another token, or the server takes the old one again. */
export function streamAlerts<A = Record<string, unknown>>(opts: StreamOptions<A>): () => void {
  const stop = new AbortController();
  void run(opts, stop.signal);
  return () => stop.abort();
}
