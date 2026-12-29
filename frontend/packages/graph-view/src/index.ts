/** What a graph of a result holds and what of it is drawn. No drawing library is loaded by this. */

export type { Asked, CameraState, Gone, Marked, Paint, Picked, Styled, View } from './draw.ts';
export type { Colours, Drawing, Position } from './graph.ts';
export { inkOn } from './ink.ts';
export {
  type Caption,
  type Drawn,
  type DrawnEdge,
  type DrawnNode,
  drawnGraph,
  MAX_EDGES,
  MAX_NODES,
  shownLine,
  shownName,
  type Tally,
} from './limits.ts';
export {
  buildGraph,
  type EdgeCell,
  type Graph,
  type GraphEdge,
  type GraphNode,
  graphSteps,
  hasEntity,
  type NodeCell,
} from './model.ts';
export type { Arrangement } from './run.ts';
export { roomOf } from './spread.ts';
export const loadDrawing = () => import('./draw.ts');
export const loadMapping = () => import('./graph.ts');
export const loadLayout = () => import('./run.ts');
