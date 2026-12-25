import { expect, test } from "vitest";
import { translator } from "../i18n";
import { type Diagram, diagram, type DiagramNode } from "./diagram";
import { getAt, newRule } from "./edit";
import { fixture, fixtures } from "./test-rules";
import type { PatternNode, Step } from "./model";

const t = translator("en");

/** What must be drawn, counted without the paths of the diagram. */
function expected(node: PatternNode): string[] {
  if (node.kind === "sequence") return ["sequence", ...node.steps.map(() => "event")];
  if (node.kind === "all_of" || node.kind === "any_of") {
    return [node.kind, ...node.items.flatMap(expected)];
  }
  return [node.kind];
}

const overlap = (a: DiagramNode, b: DiagramNode) =>
  a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

const byId = (d: Diagram, id: string) => d.nodes.find((n) => n.id === id)!;

test.each(Object.entries(fixtures()))("%s", (_, rule) => {
  const d = diagram(rule, t);
  expect(d.nodes.map((n) => n.kind)).toEqual(expected(rule.pattern));
  expect(new Set(d.nodes.map((n) => n.id)).size).toBe(d.nodes.length);
  d.nodes.forEach((a, i) => {
    expect(d.nodes.slice(i + 1).filter((b) => overlap(a, b))).toEqual([]);
    expect(Math.min(a.x, a.y, d.width - a.x - a.w, d.height - a.y - a.h)).toBeGreaterThanOrEqual(0);
    const target = getAt(rule, a.path) as PatternNode | Step;
    expect("kind" in target ? target.kind : target.event.kind).toBe(a.kind);
    expect(a.negated).toBe("mode" in target && target.mode === "not");
    expect(a.label).not.toBe("");
  });
  // a tree: one line into every box but the first, from the bottom of a box to the top of another
  expect(d.edges.map((e) => e.to).sort()).toEqual(d.nodes.slice(1).map((n) => n.id).sort());
  for (const e of d.edges) {
    const [from, to] = [byId(d, e.from), byId(d, e.to)];
    expect([e.x1, e.y1, e.x2, e.y2]).toEqual([from.x + from.w / 2, from.y + from.h, to.x + to.w / 2, to.y]);
    expect(e.y2).toBeGreaterThan(e.y1);
  }
});

test("a sequence is a chain, and its lines say how close the next event must be", () => {
  const d = diagram(fixture("sequence"), t);
  expect(d.edges.map((e) => [e.from, e.to])).toEqual(
    d.nodes.slice(1).map((n, i) => [d.nodes[i]!.id, n.id]),
  );
  expect(d.edges.map((e) => e.label)).toEqual([
    "", // before the first step
    "immediately after",
    "", // a forbidden step
    "in any combination",
    "",
    "",
    "",
    "",
  ]);
  expect(d.nodes.filter((n) => n.negated).map((n) => n.id)).toEqual(["pattern.steps.2", "pattern.steps.7"]);
});

test("the parts of a group hang from the group", () => {
  const d = diagram(fixture("groups"), t);
  expect(d.edges.filter((e) => e.from === "pattern").map((e) => e.to)).toEqual([
    "pattern.items.0",
    "pattern.items.1",
  ]);
});

test("one event is one box, and a group without parts is drawn", () => {
  expect(diagram(newRule(), t)).toMatchObject({ nodes: [{ x: 0, y: 0, kind: "event" }], edges: [] });
  const empty = { ...newRule(), pattern: { kind: "any_of" as const, items: [] } };
  expect(diagram(empty, t).nodes).toHaveLength(1);
});

test("the labels follow the language", () => {
  const labels = (lang: "en" | "es") => diagram(fixture("groups"), translator(lang)).nodes.map((n) => n.label);
  expect(labels("en")[0]).toBe("Any of these");
  expect(labels("es")[0]).toBe("Cualquiera de estos");
});
