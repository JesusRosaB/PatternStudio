/** Routes over the URL hash, so that the server only ever serves one page. */
import { useMemo, useSyncExternalStore } from "react";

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
}

function subscribe(listener: () => void): () => void {
  window.addEventListener("hashchange", listener);
  return () => window.removeEventListener("hashchange", listener);
}

export function useRoute(): Route {
  const hash = useSyncExternalStore(subscribe, () => window.location.hash);
  return useMemo(() => parseRoute(hash), [hash]);
}
