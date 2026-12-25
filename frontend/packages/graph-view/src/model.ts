/** The nodes and relationships of a result, each once, by id. It holds the cells, not copies. */
import type { Cell } from '@grax/wire';

export type NodeCell = Extract<Cell, { type: 'node' }>;
export type EdgeCell = Extract<Cell, { type: 'edge' }>;
type PathCell = Extract<Cell, { type: 'path' }>;

/** Without an entity it is a placeholder: named by an edge or a path, and in no cell. */
export type GraphNode = { id: string; entity: NodeCell | null };
export type GraphEdge = { id: string; source: string; target: string; entity: EdgeCell | null };

/** Node ids and edge ids are numbered apart. Both maps are in order of first appearance. */
export type Graph = {
  nodes: Map<string, GraphNode>;
  edges: Map<string, GraphEdge>;
  hasPath: boolean;
};

type Rows = readonly (readonly Cell[])[];

/**
 * Whether `found` is true of an entity or path in `cell`, looking no further once it is. Map keys
 * and the properties of an entity are not looked into.
 */
function some(cell: Cell, found: (held: NodeCell | EdgeCell | PathCell) => boolean): boolean {
  if (cell === null || typeof cell !== 'object') return false;
  if (Array.isArray(cell)) return cell.some((item) => some(item, found));
  switch (cell.type) {
    case 'node':
    case 'edge':
    case 'path':
      return found(cell);
    case 'map':
      for (const value of cell.entries.values()) if (some(value, found)) return true;
      return false;
    default:
      return false;
  }
}

/** The same over the first `count` rows. */
function someIn(rows: Rows, count: number, found: Parameters<typeof some>[1]): boolean {
  const end = Math.min(count, rows.length);
  for (let at = 0; at < end; at++) {
    if (rows[at]?.some((cell) => some(cell, found))) return true;
  }
  return false;
}

/** Whether there is anything to draw. */
export function hasEntity(rows: Rows, count = rows.length): boolean {
  return someIn(rows, count, () => true);
}

type Held = NodeCell | EdgeCell | PathCell;

/**
 * Each entity and path of `cell`, in order, and `undefined` for each other value passed, so that a
 * caller can pause among those too. Map keys and the properties of an entity are not looked into.
 */
function* walk(cell: Cell): Generator<Held | undefined, void> {
  if (cell !== null && typeof cell === 'object') {
    if (Array.isArray(cell)) {
      for (const item of cell) yield* walk(item);
      return;
    }
    if (cell.type === 'node' || cell.type === 'edge' || cell.type === 'path') {
      yield cell;
      return;
    }
    if (cell.type === 'map') {
      for (const value of cell.entries.values()) yield* walk(value);
      return;
    }
  }
  yield undefined;
}

/** The same of the first `count` rows. */
function* walkRows(rows: Rows, count: number): Generator<Held | undefined, void> {
  const end = Math.min(count, rows.length);
  for (let at = 0; at < end; at++) {
    for (const cell of rows[at] ?? []) yield* walk(cell);
  }
}

function nodeOf(graph: Graph, id: string): GraphNode {
  let node = graph.nodes.get(id);
  if (!node) {
    node = { id, entity: null };
    graph.nodes.set(id, node);
  }
  return node;
}

function addEdge(graph: Graph, cell: EdgeCell): void {
  const edge = graph.edges.get(cell.id);
  // A second copy of a full edge names nothing.
  if (edge?.entity) return;
  nodeOf(graph, cell.src);
  nodeOf(graph, cell.dst);
  // Setting a key that is there keeps its place in the order.
  graph.edges.set(cell.id, { id: cell.id, source: cell.src, target: cell.dst, entity: cell });
}

function* addPath(graph: Graph, path: PathCell, due: () => boolean): Generator<void, void> {
  graph.hasPath = true;
  let source: string | undefined;
  for (const [at, target] of path.nodes.entries()) {
    nodeOf(graph, target);
    // The edge before this node; the first node has none.
    const id = path.edges[at - 1];
    if (id !== undefined && source !== undefined && !graph.edges.has(id)) {
      graph.edges.set(id, { id, source, target, entity: null });
    }
    source = target;
    if (due()) yield;
  }
}

/** How many values, the nodes of paths among them, are passed between two askings to pause. */
const ASK_EVERY = 256;

/** Builds the graph of the first `count` rows, and yields wherever `due` says it is time to. */
export function* graphSteps(rows: Rows, count: number, due: () => boolean): Generator<void, Graph> {
  const graph: Graph = { nodes: new Map(), edges: new Map(), hasPath: false };
  let passed = 0;
  const paused = () => ++passed % ASK_EVERY === 0 && due();
  for (const cell of walkRows(rows, count)) {
    if (cell?.type === 'node') nodeOf(graph, cell.id).entity ??= cell;
    else if (cell?.type === 'edge') addEdge(graph, cell);
    else if (cell) yield* addPath(graph, cell, paused);
    if (paused()) yield;
  }
  return graph;
}

/** The graph of the first `count` rows, built in one go. */
export function buildGraph(rows: Rows, count = rows.length): Graph {
  // Never due, so the first step is the last.
  return graphSteps(rows, count, () => false).next().value as Graph;
}
