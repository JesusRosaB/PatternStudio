import { expect, test } from "vitest";
import { parseJson } from "../api/json";
import { translator } from ".";
import { syntaxText } from "./syntax";

const errorOf = (text: string): unknown => {
  try {
    parseJson(text);
  } catch (error) {
    return error;
  }
  throw new Error(`${text} is JSON`);
};

test.each([
  ['{"a": 1 "b": 2}', "a comma is missing (character 9)", "falta una coma (carácter 9)"],
  ['{"a" 1}', "the colon after the name of a field is missing (character 6)", "faltan los dos puntos después del nombre de un campo (carácter 6)"],
  ['{"a": }', "the value of a field is missing (character 7)", "falta el valor de un campo (carácter 7)"],
  ['{"a": 1', "the closing } is missing, or another field (at the end)", "falta la } del final u otro campo (al final)"],
  ["[1, ]", "there is a comma too many, or a value is missing (character 5)", "sobra una coma o falta un valor (carácter 5)"],
])("%s", (text, english, spanish) => {
  expect(syntaxText(translator("en"), errorOf(text))).toBe(english);
  expect(syntaxText(translator("es"), errorOf(text))).toBe(spanish);
});

// one for each message of lossless-json
test.each([
  "", "hello", "[1 2]", "[1", "{a: 1}", '{"a": 1,}', '{"a', "1 2", "-", "1.", "1e", '"\\x"', '"\\u12"', '"a\nb"',
  '{"a": 1, "a": 2}',
])("%j is explained in Spanish", (text) => {
  const error = errorOf(text);
  const spanish = syntaxText(translator("es"), error);
  expect(spanish).not.toContain((error as Error).message);
  expect(spanish).toMatch(/\((carácter \d+|al final)\)$/);
});

test("other errors", () => {
  const t = translator("es");
  expect(syntaxText(t, new RangeError("Maximum call stack size exceeded"))).toBe(t("json.tooDeep"));
  expect(syntaxText(t, new SyntaxError("something new"))).toBe("something new");
});
