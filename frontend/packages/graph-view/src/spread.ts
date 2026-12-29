/** The last step of a layout, pure: it runs in the layout's worker, and again for a new box. */
import type { Position } from './graph.ts';

/** The room that a drawing is to fill, in pixels of the screen. */
export type Room = { width: number; height: number };
/** How wide each node's name and each relationship's type are written, in pixels. */
/** With `radii`, of each node's circle, where they are not all the standard one. */
export type Written = { types: number[]; radii?: number[] };
export type Insets = { top: number; right: number; bottom: number; left: number };

/** What of a box of this size a drawing may fill. A narrow one has less to spare at its sides. */
export function roomOf(width: number, height: number, insets: Insets): Room {
  const narrow = width < 640;
  const left = narrow ? 34 : insets.left;
  const right = narrow ? 62 : insets.right;
  return { width: width - left - right, height: height - insets.top - insets.bottom };
}

/** Near enough to what is written: a little over 6 pixels a letter of a type. */
export const written = (types: string[], radii?: number[]): Written => ({
  types: types.map((type) => type.length * 6.4),
  ...(radii && { radii }),
});

/** More nodes than this are drawn small, and left where the layout has them. */
export const SPREAD_MOST = 150;
/** Of a node's circle, which holds its name: as `draw.ts` draws it. */
export const RADIUS = 28;
/** Between two circles at least, so that a line between them is seen. */
const GAP = 24;
/** A node is kept this far from a line that is not its own, beyond its radius. */
const OFF = 6;
const SMALL_BOX = 560;
/** A line that carries a type is at least this much longer than the type: the circles and head. */
const TYPE_ROOM = 22;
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

/** Times over the nodes, moving those that lie on a line. */
const PASSES = 4;
/** How far a node is tried, in clear distances from a line, the nearest first, and in what turns. */
const REACHES = [0.5, 1, 1.5, 2, 3];
const TURNS = 16;

/**
 * Moves a node off a line that is not its own and passes under it, where it would read as joined to
 * it; where the node cannot go, an end of the line moves it away. A move is made only where it brings no circle or name onto another, shortens no line below
 * its type, keeps the box that is filled, and leaves fewer such places than there were: so it ends,
 * and nothing swings. Where no move does all of that, the node stays.
 */
function clear(
  points: Position[],
  edges: [number, number][],
  { types, radii }: Written,
  gap: number,
  small: boolean,
): void {
  const radius = (at: number) => radii?.[at] ?? RADIUS;
  /** How far a node's middle is to be from a line. */
  const near = (node: number) => radius(node) + Math.min(gap, OFF);
  const own: number[][] = points.map(() => []);
  for (const [at, [source, target]] of edges.entries()) {
    if (source === target) continue;
    own[source]?.push(at);
    own[target]?.push(at);
  }
  /** How far a node is from a line; none where it is not beside the line. */
  const off = (node: number, at: number) => {
    const [source, target] = edges[at] as [number, number];
    if (node === source || node === target || source === target) return;
    const [a, b, p] = [points[source], points[target], points[node]] as Position[] as [
      Position,
      Position,
      Position,
    ];
    const [dx, dy] = [b.x - a.x, b.y - a.y];
    const length = Math.hypot(dx, dy);
    const along = ((p.x - a.x) * dx + (p.y - a.y) * dy) / (length * length || 1);
    if (!length || along <= 0 || along >= 1) return;
    const [nx, ny] = [-dy / length, dx / length];
    return Math.abs((p.x - a.x) * nx + (p.y - a.y) * ny);
  };
  const on = (node: number, at: number) =>
    (off(node, at) ?? Number.POSITIVE_INFINITY) < near(node) - 0.5;
  /** The places where this node lies on a line, or another on a line of its. */
  const faults = (node: number) => {
    let count = 0;
    for (let at = 0; at < edges.length; at++) if (on(node, at)) count++;
    for (const at of own[node] ?? []) {
      for (let other = 0; other < points.length; other++) if (on(other, at)) count++;
    }
    return count;
  };
  const crowds = (i: number) => {
    const a = points[i] as Position;
    return points.some(
      (b, j) => i !== j && Math.hypot(b.x - a.x, b.y - a.y) < near(i) + radius(j) - 0.5,
    );
  };
  /** How many of its lines have no room for their type. */
  const cramped = (node: number) =>
    small
      ? 0
      : (own[node] ?? []).filter((at) => {
          const [a, b] = (edges[at] as [number, number]).map((end) => points[end] as Position);
          const length = Math.hypot((b?.x ?? 0) - (a?.x ?? 0), (b?.y ?? 0) - (a?.y ?? 0));
          const [source, target] = edges[at] as [number, number];
          return length < (types[at] ?? 0) + radius(source) + radius(target) + TYPE_ROOM - 0.5;
        }).length;
  const xs = points.map((at) => at.x);
  const ys = points.map((at) => at.y);
  const box = [Math.min(...xs), Math.max(...xs), Math.min(...ys), Math.max(...ys)] as const;
  const fills = () => {
    const x = extent(points.map((at) => at.x));
    const y = extent(points.map((at) => at.y));
    return (
      Math.abs(x.size - (box[1] - box[0])) < 1 &&
      Math.abs(y.size - (box[3] - box[2])) < 1 &&
      Math.abs(x.middle - (box[0] + box[1]) / 2) < 1 &&
      Math.abs(y.middle - (box[2] + box[3]) / 2) < 1
    );
  };
  const moves = REACHES.flatMap((reach) =>
    Array.from({ length: TURNS }, (_, turn) => ({
      x: Math.cos((turn / TURNS) * 2 * Math.PI) * reach * (RADIUS + Math.min(gap, OFF)),
      y: Math.sin((turn / TURNS) * 2 * Math.PI) * reach * (RADIUS + Math.min(gap, OFF)),
    })),
  );
  // Each try looks at every line and node: so many of those looks at most, as in the rounds.
  let tries = Math.ceil((2 * LOOKS) / Math.max(1, edges.length + points.length));
  /** Moves one node to the nearest place that leaves it with fewer faults and nothing worse. */
  const shift = (node: number, loose: boolean) => {
    const point = points[node] as Position;
    const [before, tight] = [faults(node), cramped(node)];
    const from = { x: point.x, y: point.y };
    return moves.some(({ x, y }) => {
      if (tries-- <= 0) return false;
      point.x = from.x + x;
      point.y = from.y + y;
      if (fills() && !crowds(node) && (loose || cramped(node) <= tight) && faults(node) < before)
        return true;
      point.x = from.x;
      point.y = from.y;
      return false;
    });
  };
  for (let pass = 0; pass < PASSES; pass++) {
    // A line's type may give way, in the later passes, to a node that would else stay on a line.
    const loose = pass >= PASSES / 2;
    let moved = false;
    for (let node = 0; node < points.length; node++) {
      for (let at = 0; at < edges.length && tries > 0; at++) {
        if (
          on(node, at) &&
          [node, ...(edges[at] as [number, number])].some((each) => shift(each, loose))
        )
          moved = true;
      }
    }
    if (!moved && loose) break;
  }
}

/** The positions spread into one room. */
function place(
  positions: Position[],
  edges: [number, number][],
  { width, height, types, radii }: Room & Written,
  /** Whether the box asked for is small, which the room given here need not tell. */
  small: boolean,
): Position[] {
  // A small box has no room to hold lines long for their types: a type that does not fit is hidden.
  const gap = small ? 6 : GAP;
  const radius = (at: number) => radii?.[at] ?? RADIUS;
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
        const need = (types[at] ?? 0) + radius(source) + radius(target) + TYPE_ROOM;
        if (source !== target && radial(source, target, need)) moved = true;
      }
    }
    for (let i = 0; i < points.length; i++) {
      for (let j = i + 1; j < points.length; j++) {
        if (radial(i, j, radius(i) + radius(j) + gap)) moved = true;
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
  clear(points, edges, { types, ...(radii && { radii }) }, gap, small);
  return points;
}

/** Rounds in which circles that have grown are parted. */
const PARTING = 60;

/**
 * Parts the circles that lie on one another, each pair only as far as it needs, and moves no other.
 * Those in `fixed` stay where they are.
 */
export function apart(
  positions: Position[],
  radii: number[],
  fixed: ReadonlySet<number>,
  off = OFF,
): Position[] {
  const points = positions.map((at) => ({ ...at }));
  for (let round = 0; round < PARTING; round++) {
    let moved = false;
    for (const [i, a] of points.entries()) {
      for (let j = i + 1; j < points.length; j++) {
        const b = points[j] as Position;
        const far = (radii[i] ?? RADIUS) + (radii[j] ?? RADIUS) + off;
        const distance = Math.hypot(b.x - a.x, b.y - a.y);
        if (distance >= far - 0.5 || (fixed.has(i) && fixed.has(j))) continue;
        const [dx, dy] = distance
          ? [(b.x - a.x) / distance, (b.y - a.y) / distance]
          : [Math.cos(i + j), Math.sin(i + j)];
        const share = fixed.has(i) ? 0 : fixed.has(j) ? 1 : 0.5;
        a.x -= dx * (far - distance) * share;
        a.y -= dy * (far - distance) * share;
        b.x += dx * (far - distance) * (1 - share);
        b.y += dy * (far - distance) * (1 - share);
        moved = true;
      }
    }
    if (!moved) break;
  }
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
 * no circle on another, and lines long enough for their types where there is room.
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
