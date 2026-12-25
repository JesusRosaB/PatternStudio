/**
 * The drawing of a rule: boxes and lines with their places, from top to bottom. A sequence is a box
 * with its steps in a chain below; a group is a box with its parts side by side below.
 */
import type { T } from "../i18n";
import { describeNode, describeStep } from "./describe";
import type { Path, PatternKind, PatternNode, Rule } from "./model";

export interface DiagramNode {
  /** The path as text: "pattern.steps.0" */
  id: string;
  /** Of the pattern node, or of the step (not of the event in it) */
  path: Path;
  kind: PatternKind;
  /** Full text, in the language of `t`. It can be longer than the box. */
  label: string;
  /** A step that must not happen. Its label says so too. */
  negated: boolean;
  x: number;
  y: number;
  w: number;
  h: number;
}

export interface DiagramEdge {
  id: string;
  from: string;
  to: string;
  /** How close the next event must be; "" for the usual case */
  label: string;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
}

export interface Diagram {
  nodes: DiagramNode[];
  edges: DiagramEdge[];
  width: number;
  height: number;
}

export const BOX = { w: 240, h: 72, gapX: 32, gapY: 48 };

export function diagram(rule: Rule, t: T): Diagram {
  const nodes: DiagramNode[] = [];
  const edges: DiagramEdge[] = [];

  function box(path: Path, kind: PatternKind, label: string, negated: boolean, x: number, y: number) {
    const node = { id: path.join("."), path, kind, label, negated, x, y, w: BOX.w, h: BOX.h };
    nodes.push(node);
    return node;
  }

  function connect(from: DiagramNode, to: DiagramNode, label = "") {
    edges.push({
      id: `${from.id}>${to.id}`,
      from: from.id,
      to: to.id,
      label,
      x1: from.x + from.w / 2,
      y1: from.y + from.h,
      x2: to.x + to.w / 2,
      y2: to.y,
    });
  }

  /** Draws `node` with its left top corner at `x`, `y`; returns its box and the size of all of it. */
  function draw(node: PatternNode, path: Path, x: number, y: number) {
    const top = box(path, node.kind, describeNode(t, node), false, x, y);
    const below = y + BOX.h + BOX.gapY;
    let width = BOX.w;
    let bottom = y + BOX.h;

    if (node.kind === "sequence") {
      let last = top;
      node.steps.forEach((step, i) => {
        const negated = step.mode === "not";
        const at = below + i * (BOX.h + BOX.gapY);
        const next = box([...path, "steps", i], "event", describeStep(t, step), negated, x, at);
        const { contiguity = "relaxed" } = step;
        const plain = i === 0 || negated || contiguity === "relaxed";
        connect(last, next, plain ? "" : t(`contiguity.${contiguity}`));
        last = next;
        bottom = at + BOX.h;
      });
    } else if (node.kind === "all_of" || node.kind === "any_of") {
      let left = x;
      const parts = node.items.map((item, i) => {
        const part = draw(item, [...path, "items", i], left, below);
        left += part.width + BOX.gapX;
        bottom = Math.max(bottom, part.bottom);
        return part.top;
      });
      if (parts.length > 0) width = left - BOX.gapX - x;
      top.x = x + (width - BOX.w) / 2;
      for (const part of parts) connect(top, part);
    }
    return { top, width, bottom };
  }

  const { width, bottom } = draw(rule.pattern, ["pattern"], 0, 0);
  return { nodes, edges, width, height: bottom };
}
