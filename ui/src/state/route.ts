/** Routes over the URL hash, so that the server only ever serves one page. */
import { useEffect, useLayoutEffect, useMemo, useRef, useSyncExternalStore } from "react";
import { createStore, useStore } from "./store";

export type Route =
  | { name: "rules" }
  | { name: "rule-new" }
  | { name: "rule"; id: string }
  | { name: "test" }
  | { name: "alerts" }
  | { name: "settings" };

export function parseRoute(hash: string): Route {
  const [page, id, ...rest] = hash.replace(/^#?\/?/, "").split("/");
  if (rest.length === 0) {
    if (page === "rules" && id) {
      if (id === "new") return { name: "rule-new" };
      try {
        return { name: "rule", id: decodeURIComponent(id) };
      } catch {
        return { name: "rules" };
      }
    }
    if (!id && (page === "test" || page === "alerts" || page === "settings")) return { name: page };
  }
  return { name: "rules" };
}

export function href(route: Route): string {
  switch (route.name) {
    case "rule-new":
      return "#/rules/new";
    case "rule":
      // "new" is also a valid rule id: written differently, it is not the page for a new rule
      return `#/rules/${route.id === "new" ? "%6Eew" : encodeURIComponent(route.id)}`;
    default:
      return `#/${route.name}`;
  }
}

export function navigate(route: Route): void {
  window.location.hash = href(route);
  update(); // now, not with the event that follows
}

/** Asked before the page changes; true keeps the user on the page. */
type Guard = (to: Route) => boolean;

const listeners = new Set<() => void>();
const waiting = createStore<Route | null>(null);
let shown = window.location.hash;
let guard: Guard | null = null;

/** Takes over the address of the window, unless the guard stops it. */
function update(): void {
  const next = window.location.hash;
  if (next === shown) return;
  const to = parseRoute(next);
  if (guard?.(to)) {
    // The address has already changed. A new entry with the old one keeps the history behind it.
    window.history.pushState(null, "", shown || href({ name: "rules" }));
    waiting.set(to);
    return;
  }
  shown = next;
  for (const listener of [...listeners]) listener();
}

function subscribe(listener: () => void): () => void {
  if (listeners.size === 0) window.addEventListener("hashchange", update);
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) window.removeEventListener("hashchange", update);
  };
}

function current(): string {
  if (listeners.size === 0) shown = window.location.hash;
  return shown;
}

export function useRoute(): Route {
  const hash = useSyncExternalStore(subscribe, current);
  return useMemo(() => parseRoute(hash), [hash]);
}

/**
 * Stops leaving the page while `stops` says so. Returns the route the user wanted, for a question,
 * and what to do with the answer.
 */
export function useLeaveGuard(stops: Guard): { to: Route | null; stay(): void; leave(): void } {
  const latest = useRef(stops);
  useLayoutEffect(() => {
    latest.current = stops;
  });
  useEffect(() => {
    const mine: Guard = (to) => latest.current(to);
    guard = mine;
    return () => {
      if (guard === mine) guard = null;
      waiting.set(null);
    };
  }, []);
  const to = useStore(waiting);
  return {
    to,
    stay: () => waiting.set(null),
    leave() {
      waiting.set(null);
      const kept = guard;
      guard = null;
      if (to) navigate(to);
      guard = kept; // the next page can be shown by the same component
    },
  };
}
