/** The last step of a layout, pure: it runs in the layout's worker, and again for a new box. */
import type { Position } from './graph.ts';

/** The room that a drawing is to fill, in pixels of the screen. */
export type Room = { width: number; height: number };
/** How wide each node's name and each relationship's type are written, in pixels. */
export type Written = { names: number[]; types: number[] };
export type Insets = { top: number; right: number; bottom: number; left: number };

/** What of a box of this size a drawing may fill. A narrow one has less to spare at its sides. */
export function roomOf(width: number, height: number, insets: Insets): Room {
  const narrow = width < 640;
  const left = narrow ? 30 : insets.left;
  const right = narrow ? 46 : insets.right;
  return { width: width - left - right, height: height - insets.top - insets.bottom };
}

/** Near enough to what is written: a little over 7 pixels a letter, and 6.8 for a type. */
export const written = (names: string[], types: string[]): Written => ({
  names: names.map((name) => name.length * 7),
  types: types.map((type) => type.length * 6.8),
});

/** More nodes than this are drawn small, and left where the layout has them. */
export const SPREAD_MOST = 150;
/** A node's circle, and its name below it: as `draw.ts` draws them. */
export const RADIUS = 19;
const NAME_DOWN = 30;
const NAME_HALF_HIGH = 7;
const GAP = 8;
const SMALL_BOX = 560;
/** A line that carries a type is at least this much longer than the type: the circles and head. */
const TYPE_ROOM = 2 * RADIUS + 34;
/** The most that one direction is stretched more than the other. */
export const STRETCH = 3;
/** Rounds of pushing apart; after `HELD` of them the room and the types give way. */
const ROUNDS = 1200;
/** Each round looks at every pair: so many of those looks at most, however many nodes. */
const LOOKS = 3_000_000;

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

/** The positions spread into one room. */
function place(
  positions: Position[],
  edges: [number, number][],
  { width, height, names, types }: Room & Written,
  /** Whether the box asked for is small, which the room given here need not tell. */
  small: boolean,
): Position[] {
  // A small box has no room to hold lines long for their types: a type that does not fit is hidden.
  const gap = small ? 3 : GAP;
  const level0 = level(positions);
  // The longer axis along the longer side.
  const points = height > width ? level0.map(({ x, y }) => ({ x: -y, y: x })) : level0;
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
  const rounds = Math.min(ROUNDS, Math.ceil((2 * LOOKS) / Math.max(1, points.length ** 2)));
  const held = rounds / 2;
  for (let round = 0; round < rounds; round++) {
    let moved = false;
    if (round < held && !small) {
      for (const [at, [source, target]] of edges.entries()) {
        const need = (types[at] ?? 0) + TYPE_ROOM;
        if (source !== target && radial(source, target, need)) moved = true;
      }
    }
    for (const [i, a] of points.entries()) {
      for (let j = i + 1; j < points.length; j++) {
        const b = points[j] as Position;
        if (radial(i, j, 2 * RADIUS + gap)) moved = true;
        const [wa, wb] = [(names[i] ?? 0) / 2, (names[j] ?? 0) / 2];
        const high = RADIUS + NAME_HALF_HIGH + 2;
        // The name of each on the circle of the other, then on the other's name.
        if (boxes(a, b, b.x - a.x, b.y - a.y + NAME_DOWN, wa + RADIUS + 2, high)) moved = true;
        if (boxes(a, b, b.x - a.x, b.y - a.y - NAME_DOWN, wb + RADIUS + 2, high)) moved = true;
        if (boxes(a, b, b.x - a.x, b.y - a.y, wa + wb + 4, 2 * NAME_HALF_HIGH + 2)) moved = true;
      }
    }
    if (round < held) {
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

/** Up to this many nodes keep a natural distance, in the middle, and do not fill the box. */
const FEW = 8;
/** Their longest line, or gap, at the first fit. */
const NATURAL = 220;

/**
 * The longest line among them, or, where it is more, the widest gap between parts that no shorter
 * gap joins: parts with no line between them are kept near too.
 */
function reach(points: Position[], edges: [number, number][]): number {
  const between = (a: number, b: number) =>
    Math.hypot(
      (points[a] as Position).x - (points[b] as Position).x,
      (points[a] as Position).y - (points[b] as Position).y,
    );
  let longest = Math.max(0, ...edges.map(([a, b]) => between(a, b)));
  // Joined one at a time, each by the shortest gap there is to those already joined.
  const gaps = points.map((_, at) => (at === 0 ? 0 : between(0, at)));
  const joined = new Set([0]);
  while (joined.size < points.length) {
    let next = -1;
    for (const [at, gap] of gaps.entries()) {
      if (!joined.has(at) && (next < 0 || gap < (gaps[next] as number))) next = at;
    }
    longest = Math.max(longest, gaps[next] as number);
    joined.add(next);
    for (const [at, gap] of gaps.entries()) gaps[at] = Math.min(gap, between(next, at));
  }
  return longest;
}

/**
 * Pure: the settled positions, in pixels about the middle of the room, stretched to its shape, with
 * no circle or name on another, and lines long enough for their types where there is room.
 */
export function spread(
  positions: Position[],
  edges: [number, number][],
  room: Room & Written,
): Position[] {
  const small = room.width < SMALL_BOX;
  let { width, height } = room;
  let points = place(positions, edges, room, small);
  // A smaller room for a few nodes, until their lines are no longer than is natural.
  for (let turn = 0; positions.length <= FEW && turn < 3; turn++) {
    const longest = reach(points, edges);
    if (longest <= NATURAL * 1.15) break;
    [width, height] = [(width * NATURAL) / longest, (height * NATURAL) / longest];
    points = place(positions, edges, { ...room, width, height }, small);
  }
  return points;
}
