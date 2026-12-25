/** The layout itself, run in a worker: told in large steps, until the drawing holds still. */
import { MultiDirectedGraph } from 'graphology';
import forceAtlas2 from 'graphology-layout-forceatlas2';
import type { Position } from './graph.ts';

/** No more than this many iterations, in steps of `STEP`. */
export const ITERATIONS = 800;
export const STEP = 50;
/** A step that moves no node by this share of the drawing's width is the last. */
export const SETTLED = 0.005;

/** The room that the settled drawing is to fill, in pixels of the screen. */
export type Room = { width: number; height: number };

/** `done` iterations are behind the positions given. */
export type LayoutRequest = {
  nodes: (Position & { id: string })[];
  edges: [source: string, target: string][];
  done: number;
  /** With `room`: how wide each node's name and each relationship's type are written, in pixels. */
  room?: Room & { names: number[]; types: number[] };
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

/** More nodes than this are drawn small, and left where the layout has them. */
export const SPREAD_MOST = 150;
/** A node's circle, and its name below it: as `draw.ts` draws them. */
export const RADIUS = 19;
const NAME_DOWN = 30;
const NAME_HALF_HIGH = 7;
const GAP = 8;
/** A line that carries a type is at least this much longer than the type: the circles and head. */
const TYPE_ROOM = 2 * RADIUS + 34;
/** The most that one direction is stretched more than the other. */
export const STRETCH = 3;
/** Rounds of pushing apart; after `HELD` of them the room and the types give way. */
const ROUNDS = 1200;
const HELD = 600;

/** The longer axis of the points laid along the x axis, about their middle. */
function level(points: Position[]): Position[] {
  const mean = (of: (at: Position) => number) =>
    points.reduce((sum, at) => sum + of(at), 0) / points.length;
  const [mx, my] = [mean(({ x }) => x), mean(({ y }) => y)];
  const [xx, yy, xy] = [
    mean(({ x }) => (x - mx) ** 2),
    mean(({ y }) => (y - my) ** 2),
    mean(({ x, y }) => (x - mx) * (y - my)),
  ];
  const angle = -Math.atan2(2 * xy, xx - yy) / 2;
  const [cos, sin] = [Math.cos(angle), Math.sin(angle)];
  return points.map(({ x, y }) => ({
    x: (x - mx) * cos - (y - my) * sin,
    y: (x - mx) * sin + (y - my) * cos,
  }));
}

const extent = (values: number[]) => {
  const [low, high] = [Math.min(...values), Math.max(...values)];
  return { middle: (low + high) / 2, size: high - low };
};

/** Stretches about the middle to fill the room, one direction no more than `STRETCH` the other. */
function fill(points: Position[], room: Room, grow: boolean): void {
  const x = extent(points.map((at) => at.x));
  const y = extent(points.map((at) => at.y));
  let across = x.size > 0 ? room.width / x.size : Number.POSITIVE_INFINITY;
  let down = y.size > 0 ? room.height / y.size : Number.POSITIVE_INFINITY;
  const least = Math.min(across, down);
  if (!Number.isFinite(least)) return;
  across = Math.min(across, least * STRETCH);
  down = Math.min(down, least * STRETCH);
  // Once nodes are apart it only grows, which brings no two nearer.
  if (grow) [across, down] = [Math.max(1, across), Math.max(1, down)];
  for (const at of points) {
    at.x = (at.x - x.middle) * across;
    at.y = (at.y - y.middle) * down;
  }
}

/**
 * Pure: the settled positions, in pixels about the middle of the room, stretched to its shape, with
 * no circle or name on another, and lines long enough for their types where there is room.
 */
export function spread(
  positions: Position[],
  edges: [number, number][],
  { width, height, names, types }: NonNullable<LayoutRequest['room']>,
): Position[] {
  const points = level(positions);
  fill(points, { width, height }, false);
  /** Moves the two apart by `by` along the unit step from one to the other. */
  const part = (a: Position, b: Position, dx: number, dy: number, by: number) => {
    a.x -= (dx * by) / 2;
    a.y -= (dy * by) / 2;
    b.x += (dx * by) / 2;
    b.y += (dy * by) / 2;
  };
  /** Pushes two boxes apart the shorter way, where they overlap. */
  const boxes = (a: Position, b: Position, dx: number, dy: number, wide: number, high: number) => {
    const [ox, oy] = [wide - Math.abs(dx), high - Math.abs(dy)];
    if (ox <= 0 || oy <= 0) return false;
    if (oy <= ox) part(a, b, 0, dy < 0 ? -1 : 1, oy);
    else part(a, b, dx < 0 ? -1 : 1, 0, ox);
    return true;
  };
  /** At least `far` between the middles of two nodes. */
  const radial = (i: number, j: number, far: number) => {
    const [a, b] = [points[i] as Position, points[j] as Position];
    const distance = Math.hypot(b.x - a.x, b.y - a.y);
    if (distance >= far - 0.01) return false;
    // Two in one place part in a direction of their own.
    const [dx, dy] = distance
      ? [(b.x - a.x) / distance, (b.y - a.y) / distance]
      : [Math.cos(i + j), Math.sin(i + j)];
    part(a, b, dx, dy, far - distance);
    return true;
  };
  for (let round = 0; round < ROUNDS; round++) {
    let moved = false;
    if (round < HELD) {
      for (const [at, [source, target]] of edges.entries()) {
        const need = (types[at] ?? 0) + TYPE_ROOM;
        if (source !== target && radial(source, target, need)) moved = true;
      }
    }
    for (const [i, a] of points.entries()) {
      for (let j = i + 1; j < points.length; j++) {
        const b = points[j] as Position;
        if (radial(i, j, 2 * RADIUS + GAP)) moved = true;
        const [wa, wb] = [(names[i] ?? 0) / 2, (names[j] ?? 0) / 2];
        const high = RADIUS + NAME_HALF_HIGH + 2;
        // The name of each on the circle of the other, then on the other's name.
        if (boxes(a, b, b.x - a.x, b.y - a.y + NAME_DOWN, wa + RADIUS + 2, high)) moved = true;
        if (boxes(a, b, b.x - a.x, b.y - a.y - NAME_DOWN, wb + RADIUS + 2, high)) moved = true;
        if (boxes(a, b, b.x - a.x, b.y - a.y, wa + wb + 4, 2 * NAME_HALF_HIGH + 2)) moved = true;
      }
    }
    if (round < HELD) {
      for (const at of points) {
        at.x = Math.max(-width / 2, Math.min(width / 2, at.x));
        at.y = Math.max(-height / 2, Math.min(height / 2, at.y));
      }
    }
    if (!moved) break;
  }
  fill(points, { width, height }, true);
  return points;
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
