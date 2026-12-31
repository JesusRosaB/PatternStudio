/** Events on their way to the live server. It lives outside the Test page: a send in several requests
 * goes on, and its result waits, while the user is on another page. */
import { api, type ApiError, type Schema } from "../api/client";
import { splitBatches } from "../rule/events";
import { createStore, useStore } from "./store";

/** `reason: null`: the event is larger than a request can be, so it was not sent. */
export type Refusal = { index: number; reason: string | null };

interface Order {
  events: unknown[];
  /** The stream of each event */
  streams: string[];
  limits: { events: number; bytes: number };
}

export interface Sending extends Order {
  state: "running" | "done" | "stopped";
  /** Events that need nothing more, from the first one on */
  done: number;
  accepted: number;
  rejected: Refusal[];
  /** Why it stopped */
  error: ApiError | null;
  /** What was on the page when it first showed the result; `null`: nobody has seen it yet. */
  seenWith: string | null;
}

const store = createStore<Sending | null>(null);
let abort: AbortController | null = null;

async function run(from: Sending): Promise<void> {
  const { signal } = (abort = new AbortController());
  const { streams, events, limits } = from;
  let now: Sending = { ...from, state: "running", error: null, seenWith: null };
  const update = (change: Partial<Sending>) => store.set((now = { ...now, ...change }));
  update({});

  const first = from.done;
  const { batches, tooLarge } = splitBatches(streams.slice(first), events.slice(first), limits);
  /** Goes on to a position; the events before it that were left out are refused. */
  const advance = (to: number, change: Partial<Sending> = {}) => {
    const out = tooLarge.map((i) => first + i).filter((i) => i >= now.done && i < to);
    const rejected = [...(change.rejected ?? now.rejected), ...out.map((index) => ({ index, reason: null }))];
    update({ ...change, done: to, rejected });
  };
  for (const batch of batches) {
    const start = first + batch.start;
    advance(start);
    try {
      const answer = await api.post<Schema<"IngestOut">>("/v2/events", { stream: batch.stream, events: batch.events }, { signal });
      if (signal.aborted) return;
      advance(start + batch.events.length, {
        accepted: now.accepted + answer.accepted,
        rejected: [...now.rejected, ...answer.rejected.map((r) => ({ index: start + r.index, reason: r.reason }))],
      });
    } catch (cause) {
      if (!signal.aborted) update({ state: "stopped", error: cause as ApiError });
      return;
    }
  }
  advance(events.length, { state: "done" });
}

export const live = {
  get: store.get,
  send(order: Order): void {
    if (store.get()?.state === "running") return;
    void run({ ...order, state: "running", done: 0, accepted: 0, rejected: [], error: null, seenWith: null });
  },
  /** Sends what is left after a failure. */
  resume(): void {
    const now = store.get();
    if (now?.state === "stopped") void run(now);
  },
  /** The page shows the result next to `page`. It goes away when the page has something else. */
  seen(page: string): void {
    const now = store.get();
    if (!now || now.state === "running" || now.seenWith === page) return;
    store.set(now.seenWith === null ? { ...now, seenWith: page } : null);
  },
  /** For tests: start as a new tab does. */
  reset(): void {
    abort?.abort();
    store.set(null);
  },
};

export const useLive = (): Sending | null => useStore(store);

window.addEventListener("beforeunload", (e) => {
  if (store.get()?.state === "running") e.preventDefault();
});
