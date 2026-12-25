/** What of a graph is drawn: so many nodes and edges at most, and how many are left out. */
import type { EdgeCell, Graph, GraphEdge, GraphNode, NodeCell } from './model.ts';

export const MAX_NODES = 1_000;
export const MAX_EDGES = 3_000;

/** The caller's words for an entity; it bounds and escapes them. */
export type Caption = (entity: NodeCell | EdgeCell) => string;

export type DrawnNode = GraphNode & { caption: string };
/** A path carries no direction, so a placeholder edge has no arrow. */
export type DrawnEdge = GraphEdge & { caption: string; arrow: boolean };

export type Drawn = {
  nodes: DrawnNode[];
  edges: DrawnEdge[];
  /** Counts of ids. A note is due when either is above zero. */
  leftOutNodes: number;
  leftOutEdges: number;
  /** There is a path and no full node, drawn or not: the nodes are worth returning too. */
  pathsOnly: boolean;
};

export function drawnGraph(graph: Graph, caption: Caption): Drawn {
  const captioned = ({ id, entity }: GraphNode | GraphEdge) => (entity ? caption(entity) : id);

  const nodes: DrawnNode[] = [];
  const kept = new Set<string>();
  let full = false;
  for (const node of graph.nodes.values()) {
    if (node.entity) full = true;
    if (nodes.length >= MAX_NODES) continue;
    kept.add(node.id);
    nodes.push({ ...node, caption: captioned(node) });
  }

  const edges: DrawnEdge[] = [];
  for (const edge of graph.edges.values()) {
    if (edges.length >= MAX_EDGES) break;
    if (!kept.has(edge.source) || !kept.has(edge.target)) continue;
    edges.push({ ...edge, caption: captioned(edge), arrow: edge.entity !== null });
  }

  return {
    nodes,
    edges,
    leftOutNodes: graph.nodes.size - nodes.length,
    leftOutEdges: graph.edges.size - edges.length,
    pathsOnly: graph.hasPath && !full,
  };
}
