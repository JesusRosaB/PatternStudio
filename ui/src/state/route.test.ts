import { act, renderHook } from "@testing-library/react";
import { expect, test } from "vitest";
import { href, navigate, parseRoute, type Route, useLeaveGuard, useRoute } from "./route";

test.each<Route>([
  { name: "rules" },
  { name: "rule-new" },
  { name: "rule", id: "a.b:c_d-1" },
  { name: "rule", id: "new" },
  { name: "rule", id: ".." },
  { name: "test" },
  { name: "alerts" },
  { name: "settings" },
])("%j survives its address", (route) => {
  expect(parseRoute(href(route))).toEqual(route);
});

test.each(["", "#", "#/", "#/nope", "#/rules/", "#/rules/%E0%A4%A", "#/rules/a/b", "#/test/x"])(
  "%j leads to the rules",
  (hash) => {
    expect(parseRoute(hash)).toEqual({ name: "rules" });
  },
);

const settled = () => act(() => new Promise((r) => setTimeout(r, 30)));

test("a guard keeps the page, also for the Back button, until the user leaves", async () => {
  window.location.hash = "#/alerts";
  await settled();
  window.location.hash = "#/rules/a";
  await settled();
  let stops = true;
  const { result } = renderHook(() => ({ route: useRoute(), guard: useLeaveGuard(() => stops) }));
  act(() => window.history.back());
  await settled();
  expect(result.current.route).toEqual({ name: "rule", id: "a" });
  expect(window.location.hash).toBe("#/rules/a");
  expect(result.current.guard.to).toEqual({ name: "alerts" });

  act(() => result.current.guard.stay());
  expect(result.current.guard.to).toBeNull();
  act(() => navigate({ name: "test" }));
  expect(result.current.route).toEqual({ name: "rule", id: "a" });
  act(() => result.current.guard.leave());
  expect(result.current.route).toEqual({ name: "test" });

  act(() => navigate({ name: "settings" })); // it still guards the next page
  expect(result.current.route).toEqual({ name: "test" });
  stops = false;
  act(() => navigate({ name: "settings" }));
  expect(result.current.route).toEqual({ name: "settings" });
});
