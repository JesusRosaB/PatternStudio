/** The live alerts. Read with `fetch`, as `EventSource` cannot send the token header. */
import { session } from "../state/session";
import { authHeaders } from "./client";
import { parseJson } from "./json";

export interface SseEvent {
  event: string;
  data: string;
  /** The last id seen, which an event without one keeps. */
  id: string | null;
}

/** Feed it text in pieces of any size; it returns the events that are complete. */
export function sseParser(): (chunk: string) => SseEvent[] {
  let buffer = "";
  let scanned = 0; // no line break before this position
  let event = "";
  let data: string[] = [];
  let id: string | null = null;

  function line(text: string, out: SseEvent[]): void {
    if (text === "") {
      if (data.length > 0) out.push({ event: event || "message", data: data.join("\n"), id });
      event = "";
      data = [];
      return;
    }
    const colon = text.indexOf(":");
    if (colon === 0) return; // a comment, such as the heartbeat
    const field = colon < 0 ? text : text.slice(0, colon);
    const value = colon < 0 ? "" : text.slice(colon + 1).replace(/^ /, "");
    if (field === "event") event = value;
    else if (field === "data") data.push(value);
    else if (field === "id" && !value.includes("\0")) id = value;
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
  /** Start after this alert (`latest_seq` of `GET /v2/alerts`); without it, with the next one. */
  after?: number;
  onAlert(alert: A): void;
  onState(state: StreamState): void;
  /** Alerts between the last one received and the next one are lost, or the server restarted. */
  onGap?(): void;
}

const FIRST_WAIT_MS = 1_000;
const MAX_WAIT_MS = 30_000;
/** The server sends a heartbeat every 15 s by default. A connection that is silent for longer than
 * this is dead, as after the computer slept. */
const SILENCE_MS = 90_000;

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal.addEventListener("abort", done);
  });
}

async function run<A>(opts: StreamOptions<A>, stop: AbortSignal): Promise<void> {
  const query = opts.ruleId === undefined ? "" : `?rule_id=${encodeURIComponent(opts.ruleId)}`;
  let lastId = opts.after === undefined ? null : String(opts.after);
  let failures = 0;
  let state: StreamState | null = null;
  const report = (next: StreamState) => {
    if (next !== state) opts.onState((state = next));
  };

  while (!stop.aborted) {
    const connection = new AbortController();
    const cut = () => connection.abort();
    stop.addEventListener("abort", cut);
    let silence = setTimeout(cut, SILENCE_MS);
    let retryAfterMs = 0;
    try {
      const { token } = session.get();
      const headers: Record<string, string> = {
        Accept: "text/event-stream",
        ...authHeaders(token),
      };
      if (lastId !== null) headers["Last-Event-ID"] = lastId;
      const response = await fetch(`/v2/alerts/stream${query}`, {
        headers,
        cache: "no-store",
        signal: connection.signal,
      }).catch(() => null);
      if (stop.aborted) return;
      if (response?.status === 401) {
        session.denied(token);
        report("denied");
        return;
      }
      const type = response?.headers.get("Content-Type") ?? "";
      if (response?.ok && response.body && type.startsWith("text/event-stream")) {
        report("open");
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        const parse = sseParser();
        for (;;) {
          const part = await reader.read().catch(() => null);
          if (stop.aborted) return;
          if (part === null || part.done) break;
          failures = 0;
          clearTimeout(silence);
          silence = setTimeout(cut, SILENCE_MS);
          for (const { event, data, id } of parse(decoder.decode(part.value, { stream: true }))) {
            if (event === "alert") {
              if (id !== null) lastId = id; // first, so that a failing callback gets it once
              opts.onAlert(parseJson(data) as A);
            } else if (event === "gap") {
              // After a restart the numbers start again at 1: our old id would skip new alerts.
              const { oldest_seq } = parseJson(data) as { oldest_seq: number };
              lastId = String(oldest_seq - 1);
              opts.onGap?.();
            }
            if (stop.aborted) return; // stopped by the callback
          }
        }
      } else {
        retryAfterMs = Number(response?.headers.get("Retry-After") ?? 0) * 1000 || 0;
      }
    } finally {
      clearTimeout(silence);
      stop.removeEventListener("abort", cut);
      connection.abort();
    }
    report("retrying");
    if (stop.aborted) return;
    const backOff = FIRST_WAIT_MS * 2 ** Math.min(failures++, 5);
    await sleep(Math.min(MAX_WAIT_MS, Math.max(backOff, retryAfterMs)), stop);
  }
}

/** Follow the alerts until the returned function is called. It reconnects by itself, except after
 * "denied": start it again when the token changes (`useSession().version`). */
export function streamAlerts<A = Record<string, unknown>>(opts: StreamOptions<A>): () => void {
  const stop = new AbortController();
  void run(opts, stop.signal);
  return () => stop.abort();
}
