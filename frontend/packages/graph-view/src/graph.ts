/** The graph that is handed to the drawing: what is drawn, how it looks, and where it begins. */
import { MultiDirectedGraph } from 'graphology';
import type { Drawn } from './limits.ts';

export type Position = { x: number; y: number };
/** A ring is a placeholder: hollow, as nothing is known of it but its id. */
export type NodeAttributes = Position & {
  size: number;
  color: string;
  label: string;
  ring: boolean;
  /** Of its circle at the first fit, where the reader has chosen another size. */
  radius?: number;
};
export type EdgeAttributes = { size: number; color: string; label: string; arrow: boolean };
export type Drawing = MultiDirectedGraph<NodeAttributes, EdgeAttributes>;

/** The caller's colours, read anew for each drawing. */
export type Colours = {
  /** By a node's first label; `undefined` when it has none. Asked for in node order. */
  label: (label: string | undefined) => string;
  placeholder: string;
  edge: string;
};

export const NODE_SIZE = 8;
export const EDGE_SIZE = 1.5;

const GOLDEN_ANGLE = Math.PI * (3 - Math.sqrt(5));

/**
 * Where the node at `at` begins: on a spiral, further out than all before it, so that no two are
 * equal. The layout cannot part two nodes that are in one place.
 */
export function seedPosition(at: number): Position {
  const radius = 10 * Math.sqrt(at + 0.5);
  return { x: radius * Math.cos(at * GOLDEN_ANGLE), y: radius * Math.sin(at * GOLDEN_ANGLE) };
}

/** `kept` holds where an earlier layout left a node; any other node is seeded. */
export function mapGraph(
  drawn: Drawn,
  colours: Colours,
  kept?: ReadonlyMap<string, Position>,
): Drawing {
  const drawing: Drawing = new MultiDirectedGraph();
  for (const [at, { id, entity, caption }] of drawn.nodes.entries()) {
    const { x, y } = kept?.get(id) ?? seedPosition(at);
    drawing.addNode(id, {
      x,
      y,
      size: NODE_SIZE,
      color: entity ? colours.label(entity.labels[0]) : colours.placeholder,
      label: caption,
      ring: entity === null,
    });
  }
  for (const { id, source, target, caption, arrow } of drawn.edges) {
    drawing.addDirectedEdgeWithKey(id, source, target, {
      size: EDGE_SIZE,
      color: colours.edge,
      label: caption,
      arrow,
    });
  }
  return drawing;
}
