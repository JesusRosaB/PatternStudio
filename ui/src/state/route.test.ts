import { expect, test } from "vitest";
import { href, parseRoute, type Route } from "./route";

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
