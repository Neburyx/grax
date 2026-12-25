/** What a graph of a result holds and what of it is drawn. No drawing library is loaded by this. */
export {
  type Caption,
  type Drawn,
  type DrawnEdge,
  type DrawnNode,
  drawnGraph,
  MAX_EDGES,
  MAX_NODES,
} from './limits.ts';
export {
  buildGraph,
  type EdgeCell,
  type Graph,
  type GraphEdge,
  type GraphNode,
  hasEntity,
  type NodeCell,
} from './model.ts';
export type { Paint, View } from './draw.ts';
export type { Colours, Drawing, Position } from './graph.ts';
export type { Arrangement } from './run.ts';
export const loadDrawing = () => import('./draw.ts');
export const loadMapping = () => import('./graph.ts');
export const loadLayout = () => import('./run.ts');
