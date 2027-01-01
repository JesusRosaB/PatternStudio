import { screen } from "@testing-library/react";
import { beforeEach, expect, test } from "vitest";
import { freshTab, openApp, reply, RULE, storedOut } from "../editor/test-app";
import { newNode } from "../rule/edit";
import type { PatternNode, Rule } from "../rule/model";
import { runBounds } from "./RuleBounds";

beforeEach(freshTab);

const step = (stream: string, quantifier: unknown = null) => ({
  ...newNode("sequence").steps[0]!,
  event: { ...newNode("event"), stream },
  quantifier,
});
const withSteps = (...steps: unknown[]): Rule => ({
  ...RULE,
  pattern: { ...newNode("sequence"), steps } as PatternNode,
});

test("only a repeating step without max has a bound, the server default when it states none", () => {
  const rule = withSteps(
    step("a"),
    step("b", { min: 1, max: null }),
    step("c", { min: 1, max: 5 }),
    step("d", { min: 2, max: null, max_run_events: 50 }),
  );
  expect(runBounds(rule)).toEqual([
    { step: 2, bound: 1000 },
    { step: 4, bound: 50 },
  ]);
  expect(runBounds(RULE)).toEqual([]);
  expect(runBounds(null)).toEqual([]);
});

test("the page of a stored rule shows the bound and the overflows", async () => {
  const rule = { ...withSteps(step("a"), step("b", { min: 1, max: null })), id: "hot" };
  await openApp("#/rules/hot", {
    "GET /v2/rules/hot": () => reply({ ...storedOut(rule), overflow: { count: 2, last_ms: 1_700_000_000_000 } }),
  });
  expect(await screen.findByText(/Step 2 keeps at most 1,000 events/)).toBeTruthy();
  expect(await screen.findByText(/Overflows so far: 2/)).toBeTruthy();
});

test("a rule without overflows says so", async () => {
  const rule = { ...withSteps(step("a"), step("b", { min: 1, max: null, max_run_events: 20 })), id: "hot" };
  await openApp("#/rules/hot", {
    "GET /v2/rules/hot": () => reply({ ...storedOut(rule), overflow: { count: 0, last_ms: null } }),
  });
  expect(await screen.findByText(/Step 2 keeps at most 20 events/)).toBeTruthy();
  expect(await screen.findByText("No overflow so far.")).toBeTruthy();
});
