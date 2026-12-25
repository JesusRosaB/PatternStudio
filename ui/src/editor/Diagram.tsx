import { useLayoutEffect, useMemo, useRef, useState } from "react";
import { useT } from "../i18n";
import { type DiagramEdge, diagram } from "../rule/diagram";
import type { Path, Rule } from "../rule/model";
import { Icon } from "../ui";

function curve({ x1, y1, x2, y2 }: DiagramEdge): string {
  const middle = (y1 + y2) / 2;
  return x1 === x2 ? `M${x1} ${y1}V${y2}` : `M${x1} ${y1}C${x1} ${middle} ${x2} ${middle} ${x2} ${y2}`;
}

const MIN_SCALE = 0.8; // smaller text is hard to read: then it scrolls

/** How much to shrink something of `width` pixels so that it fits into the element of `ref`. */
function useFit(width: number) {
  const ref = useRef<HTMLDivElement>(null);
  const [room, setRoom] = useState(Infinity);
  useLayoutEffect(() => {
    const element = ref.current;
    if (!element || typeof ResizeObserver === "undefined") return; // jsdom has none
    const observer = new ResizeObserver(([entry]) => entry && setRoom(entry.contentRect.width));
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return { ref, scale: Math.max(MIN_SCALE, Math.min(1, room / width)) };
}

/** The drawing of a rule. A box leads to its block. */
export function Diagram({
  rule,
  problems,
  onOpen,
}: {
  rule: Rule;
  problems: ReadonlySet<string>;
  onOpen(path: Path): void;
}) {
  const t = useT();
  const { nodes, edges, width, height } = useMemo(() => diagram(rule, t), [rule, t]);
  const { ref, scale } = useFit(width);
  return (
    <div ref={ref} className="diagram" role="region" aria-label={t("view.diagram")} tabIndex={0}>
      <div className="diagram-area" style={{ inlineSize: width, blockSize: height, zoom: scale }}>
        <svg width={width} height={height} aria-hidden="true">
          <defs>
            <marker id="ps-arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto">
              <path d="M0 0L8 4L0 8z" />
            </marker>
          </defs>
          {edges.map((edge) => (
            <path key={edge.id} className="edge" d={curve(edge)} markerEnd="url(#ps-arrow)" />
          ))}
        </svg>
        {edges.map(
          (edge) =>
            edge.label && (
              <span
                key={edge.id}
                className="edge-label"
                style={{ insetInlineStart: (edge.x1 + edge.x2) / 2, insetBlockStart: (edge.y1 + edge.y2) / 2 }}
              >
                {edge.label}
              </span>
            ),
        )}
        {nodes.map((node) => (
          <button
            type="button"
            key={node.id}
            className={`box ${node.kind} ${node.negated ? "negated" : ""}`}
            data-problem={problems.has(node.id) || undefined}
            title={node.label}
            style={{
              insetInlineStart: node.x,
              insetBlockStart: node.y,
              inlineSize: node.w,
              blockSize: node.h,
            }}
            onClick={() => onOpen(node.path)}
          >
            <Icon name={node.negated ? "cross" : node.kind} />
            <span className="box-text">{node.label}</span>
          </button>
        ))}
      </div>
    </div>
  );
}
