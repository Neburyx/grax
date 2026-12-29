/** What of a graph is drawn: so many nodes and edges at most, and how many are left out. */
import type { Styled } from './draw.ts';
import type { EdgeCell, Graph, GraphEdge, GraphNode, NodeCell } from './model.ts';

export const MAX_NODES = 1_000;
export const MAX_EDGES = 3_000;

/** The caller's words for an entity; it bounds and escapes them. */
export type Caption = (entity: NodeCell | EdgeCell) => string;

export type DrawnNode = GraphNode & { caption: string };
/** A path carries no direction, so a placeholder edge has no arrow. */
export type DrawnEdge = GraphEdge & { caption: string; arrow: boolean };

/** How many of a label or type are drawn, and how many the result holds. */
export type Tally = { drawn: number; all: number };

export type Drawn = {
  /** By a node's first label, `undefined` for none. Nodes known by id alone are not among them. */
  labels: Map<string | undefined, Tally>;
  /** By a relationship's type. Those known by id alone are not among them. */
  types: Map<string, Tally>;
  nodes: DrawnNode[];
  edges: DrawnEdge[];
  /** Counts of ids. A note is due when either is above zero. */
  leftOutNodes: number;
  leftOutEdges: number;
  /** There is a path and no full node, drawn or not: the nodes are worth returning too. */
  pathsOnly: boolean;
};

function tally<K>(counts: Map<K, Tally>, key: K, drawn: boolean): void {
  let count = counts.get(key);
  if (!count) {
    count = { drawn: 0, all: 0 };
    counts.set(key, count);
  }
  count.all++;
  if (drawn) count.drawn++;
}

export function drawnGraph(graph: Graph, caption: Caption): Drawn {
  const captioned = ({ id, entity }: GraphNode | GraphEdge) => (entity ? caption(entity) : id);

  const nodes: DrawnNode[] = [];
  const kept = new Set<string>();
  let full = false;
  const labels: Drawn['labels'] = new Map();
  for (const node of graph.nodes.values()) {
    if (node.entity) {
      full = true;
      tally(labels, node.entity.labels[0], nodes.length < MAX_NODES);
    }
    if (nodes.length >= MAX_NODES) continue;
    kept.add(node.id);
    nodes.push({ ...node, caption: captioned(node) });
  }

  const edges: DrawnEdge[] = [];
  const types: Drawn['types'] = new Map();
  for (const edge of graph.edges.values()) {
    const drawn = edges.length < MAX_EDGES && kept.has(edge.source) && kept.has(edge.target);
    if (edge.entity) tally(types, edge.entity.relationshipType, drawn);
    if (!drawn) continue;
    edges.push({ ...edge, caption: captioned(edge), arrow: edge.entity !== null });
  }

  return {
    labels,
    types,
    nodes,
    edges,
    leftOutNodes: graph.nodes.size - nodes.length,
    leftOutEdges: graph.edges.size - edges.length,
    pathsOnly: graph.hasPath && !full,
  };
}

/** What a node is called wherever it is named to the reader: what stands in its circle, whole. */
export const shownName = (node: { id: string; whole?: string }, styled?: Styled) =>
  styled?.nodes.get(node.id)?.whole ?? node.whole ?? node.id;

/** What stands on a relationship's line. */
export const shownLine = (edge: { id: string; caption?: string }, styled?: Styled) =>
  styled?.edges.get(edge.id)?.text ?? edge.caption ?? edge.id;
