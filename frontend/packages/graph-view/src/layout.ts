/** The layout itself, run in a worker: told in large steps, until the drawing holds still. */
import { MultiDirectedGraph } from 'graphology';
import forceAtlas2 from 'graphology-layout-forceatlas2';
import type { Position } from './graph.ts';
import { arrangeLarge } from './large.ts';
import { type Room, SPREAD_MOST, spread, type Written } from './spread.ts';

export type { Room };

/** No more than this many iterations, in steps of `STEP`. */
export const ITERATIONS = 800;
export const STEP = 50;
/** A step that moves no node by this share of the drawing's width is the last. */
export const SETTLED = 0.005;

/** `done` iterations are behind the positions given. */
export type LayoutRequest = {
  nodes: (Position & { id: string })[];
  edges: [source: string, target: string][];
  done: number;
  /** With `room`: how wide each node's name and each relationship's type are written, in pixels. */
  room?: Room & Written;
};
/** Positions are in the order of the request's nodes. */
export type LayoutStep = { positions: Position[]; done: number; final: boolean };

/** The middle of the positions and their greater side: what a drawing fitted to its view shows. */
function frame(positions: Position[]) {
  let [left, right, low, high] = [Infinity, -Infinity, Infinity, -Infinity];
  for (const { x, y } of positions) {
    left = Math.min(left, x);
    right = Math.max(right, x);
    low = Math.min(low, y);
    high = Math.max(high, y);
  }
  return { x: (left + right) / 2, y: (low + high) / 2, width: Math.max(right - left, high - low) };
}

/** The furthest any node is seen to move: a shift or a growth of the whole drawing is not seen. */
function moved(before: Position[], after: Position[]): number {
  const from = frame(before);
  const to = frame(after);
  let furthest = 0;
  for (const [at, { x, y }] of after.entries()) {
    const was = before[at] as Position;
    const dx = (x - to.x) / to.width - (was.x - from.x) / from.width;
    const dy = (y - to.y) / to.width - (was.y - from.y) / from.width;
    furthest = Math.max(furthest, Math.hypot(dx, dy));
  }
  return furthest;
}

export function arrange(request: LayoutRequest, post: (step: LayoutStep) => void): void {
  const graph = new MultiDirectedGraph<Position>();
  for (const { id, x, y } of request.nodes) graph.addNode(id, { x, y });
  for (const [source, target] of request.edges) graph.addDirectedEdge(source, target);
  const read = () => graph.mapNodes((_id, { x, y }) => ({ x, y }));
  const inferred = forceAtlas2.inferSettings(graph.order);
  const slowDown = 1 + Math.log(graph.order);

  let { done } = request;
  let before = read();
  let final = done >= ITERATIONS;
  const at = new Map(request.nodes.map(({ id }, index) => [id, index]));
  const ends = request.edges.map(([source, target]): [number, number] => [
    at.get(source) ?? 0,
    at.get(target) ?? 0,
  ]);
  const finished = (positions: Position[]) =>
    request.room && request.nodes.length <= SPREAD_MOST
      ? spread(positions, ends, request.room)
      : positions;
  // A large drawing is laid out by its structure, in one step that goes by nothing but that.
  if (request.nodes.length > SPREAD_MOST) {
    post({
      positions: arrangeLarge(request.nodes.length, ends, request.room, request.room?.radii),
      done: ITERATIONS,
      final: true,
    });
    return;
  }
  // One that was stopped at its last step still has to be spread.
  if (final && request.room) post({ positions: finished(before), done, final });
  while (!final) {
    const iterations = Math.min(STEP, ITERATIONS - done);
    // Cooling: each step moves half as freely as the one before. It goes by what is done alone, so
    // that a layout stopped and resumed is the same layout.
    const settings = {
      ...inferred,
      barnesHutOptimize: true,
      slowDown: slowDown * 2 ** (done / STEP),
    };
    forceAtlas2.assign(graph, { iterations, settings });
    done += iterations;
    const positions = read();
    final = done >= ITERATIONS || moved(before, positions) < SETTLED;
    post({ positions: final ? finished(positions) : positions, done, final });
    before = positions;
  }
}
