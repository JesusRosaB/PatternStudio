import { act, renderHook } from "@testing-library/react";
import { expect, test } from "vitest";
import { errorText, setLang, useT } from ".";
import { en } from "./en";
import { es } from "./es";

test("English and Spanish have the same keys and parameters", () => {
  expect(Object.keys(es).sort()).toEqual(Object.keys(en).sort());
  const params = (text: string) => (text.match(/\{\w+\}/g) ?? []).sort();
  for (const key of Object.keys(en) as (keyof typeof en)[]) {
    expect(es[key].trim(), key).not.toBe("");
    expect(params(es[key]), key).toEqual(params(en[key]));
  }
});

test("t fills parameters as text and follows the language", () => {
  setLang("en");
  const { result } = renderHook(useT);
  expect(result.current("page.rule", { id: "$& <b>" })).toBe("Rule $& <b>");
  act(() => setLang("es"));
  expect(result.current("page.rule", { id: "a" })).toBe("Regla a");
  expect(errorText(result.current, { code: "network", message: "x" })).toBe(es["error.network"]);
  expect(errorText(result.current, { code: "other", message: "x" })).toBe("x");
});
