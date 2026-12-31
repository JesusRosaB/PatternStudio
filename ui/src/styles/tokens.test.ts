import { readFileSync } from "node:fs";
import { expect, test } from "vitest";

const css = readFileSync("src/styles/tokens.css", "utf8");

/** The colour of a token in both themes. */
function colours(name: string): [string, string] {
  const both = css.match(new RegExp(`--${name}: light-dark\\((#\\w{6}), (#\\w{6})\\)`));
  if (both) return [both[1]!, both[2]!];
  const one = css.match(new RegExp(`--${name}: (#\\w{6});`));
  if (!one) throw new Error(`no colour ${name}`);
  return [one[1]!, one[1]!];
}

function luminance(hex: string): number {
  const [r, g, b] = [1, 3, 5].map((i) => {
    const c = Number.parseInt(hex.slice(i, i + 2), 16) / 255;
    return c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4;
  }) as [number, number, number];
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}

function contrast(a: string, b: string): number {
  const [x, y] = [luminance(a), luminance(b)].sort((p, q) => q - p) as [number, number];
  return (x + 0.05) / (y + 0.05);
}

const surfaces = ["bg", "surface", "surface-sunken", "surface-hover"];
const pairs: [string, string, number][] = [
  ...surfaces.flatMap((s): [string, string, number][] => [
    ["text", s, 4.5],
    ["muted", s, 4.5],
    ["accent", s, 4.5],
  ]),
  ...["accent", "info", "success", "warning", "danger"].flatMap(
    (tone): [string, string, number][] => [
      [tone, `${tone}-soft`, 4.5],
      [tone, "surface", 4.5],
      ["text", `${tone}-soft`, 4.5],
    ],
  ),
  ["on-brand", "brand-red", 4.5],
  ["on-brand", "brand-yellow", 4.5],
  ["control-line", "surface", 3],
  ["control-line", "bg", 3],
];

test.each(pairs)("%s on %s has a contrast of at least %d", (front, back, least) => {
  const [f, b] = [colours(front), colours(back)];
  expect(contrast(f[0], b[0]), "light").toBeGreaterThanOrEqual(least);
  expect(contrast(f[1], b[1]), "dark").toBeGreaterThanOrEqual(least);
});
