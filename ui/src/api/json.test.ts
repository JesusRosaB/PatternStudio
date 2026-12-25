import { expect, test } from "vitest";
import { isNumeric, LosslessNumber, parseJson, toJson } from "./json";

test.each([
  '{"a":12345678901234567890}',
  '{"a":9007199254740993}',
  '{"a":-9007199254740993,"b":18014398509481984}',
  '{"a":[30.0,1e5,1E+22,1e-07,-0,-0.0,0.1000000000000000055,1e400]}',
  '{"a":[0,1,-1,0.1,2.5,9007199254740991],"b":null,"c":true,"d":"\\"\\\\\\n<é"}',
  '{"__proto__":{"x":1},"constructor":2}',
])("%s comes back with the same text", (text) => {
  expect(toJson(parseJson(text))).toBe(text);
});

test("usual numbers are plain numbers, the others keep their digits", () => {
  expect(parseJson("[1,2.5]")).toEqual([1, 2.5]);
  const [big, float] = parseJson("[12345678901234567890,30.0]") as unknown[];
  expect(big).toBeInstanceOf(LosslessNumber);
  expect(String(big)).toBe("12345678901234567890");
  expect(isNumeric(float) && Number(float)).toBe(30);
  expect(isNumeric("30")).toBe(false);
});

test("bad JSON throws a SyntaxError", () => {
  for (const text of ["", "{", '{"a":1,"a":2}', "01", "NaN"]) {
    expect(() => parseJson(text)).toThrow(SyntaxError);
  }
});

test("indents", () => {
  expect(toJson({ a: [1] }, 2)).toBe('{\n  "a": [\n    1\n  ]\n}');
});
