/**
 * The layout of a large drawing, pure, run in the layout's worker. It goes by the structure: nodes
 * with one neighbour stand in rings around it, what has rings is moved as one disc until no two
 * overlap and joined ones are near, and parts with no line between them are set side by side. The
 * unit is the pixel of a drawing at its natural size.
 */
import type { Position } from './graph.ts';
import { RADIUS, type Room } from './spread.ts';

/** Between two circles of a ring, and between two discs. */
const BESIDE = 12;
const APART = 26;
/** The shortest line from a node to its ring, between the circles. */
const LINE = 46;
/** Between two rings of one node, and between two separate parts. */
const RINGS = 16;
const PARTS = 90;
const ROUNDS = 320;
/** A ring holds this share more than its first size has room for, before a second ring is begun. */
const STRETCHED = 1.5;
/** A node alone with its rings is widened up to this, towards the shape of the box. */
const WIDEST = 2.4;

type Disc = Position & {
  node: number;
  radius: number;
  /** Its own circle and the rings around it. */
  size: number;
  petals: number[];
  rings: { radius: number; count: number }[];
};

/** The rings for `count` circles of `petal` around one of `middle`. */
function ringsOf(count: number, middle: number, petal: number) {
  const first = middle + petal + LINE;
  const fits = (radius: number) => Math.floor((2 * Math.PI * radius) / (2 * petal + BESIDE));
  if (count === 0) return [];
  if (count <= fits(first) * STRETCHED) {
    return [{ radius: Math.max(first, (count * (2 * petal + BESIDE)) / (2 * Math.PI)), count }];
  }
  const radii: number[] = [];
  let room = 0;
  for (let radius = first; room < count; radius += 2 * petal + RINGS) {
    radii.push(radius);
    room += fits(radius);
  }
  // Each ring as full as the others.
  let left = count;
  return radii.map((radius, at) => {
    const share = at === radii.length - 1 ? left : Math.round((fits(radius) * count) / room);
    const taken = Math.min(left, share);
    left -= taken;
    return { radius, count: taken };
  });
}

/** Where the discs begin: each branch of a breadth-first tree in a sector of its size. */
function seed(discs: Disc[], near: number[][]): void {
  let root = 0;
  for (const [at, disc] of discs.entries()) {
    const best = discs[root] as Disc;
    const [mine, its] = [near[at]?.length ?? 0, near[root]?.length ?? 0];
    if (mine > its || (mine === its && disc.size > best.size)) root = at;
  }
  const order = [root];
  const parent = new Map([[root, -1]]);
  for (let next = 0; next < order.length; next++) {
    const at = order[next] as number;
    for (const other of near[at] ?? []) {
      if (parent.has(other)) continue;
      parent.set(other, at);
      order.push(other);
    }
  }
  const weight = discs.map(({ size }) => size * size);
  for (let next = order.length - 1; next > 0; next--) {
    const at = order[next] as number;
    const up = parent.get(at) as number;
    weight[up] = (weight[up] as number) + (weight[at] as number);
  }
  const sector = new Map([[root, [0, 2 * Math.PI]]]);
  const depth = new Map([[root, 0]]);
  for (const at of order) {
    const [from, to] = sector.get(at) as [number, number];
    const children = (near[at] ?? []).filter((other) => parent.get(other) === at);
    const total = children.reduce((sum, child) => sum + (weight[child] as number), 0);
    let start = from;
    for (const [nth, child] of children.entries()) {
      const width = ((to - from) * (weight[child] as number)) / total;
      sector.set(child, [start, start + width]);
      // Many children of one do not all stand at one distance.
      const out =
        (depth.get(at) as number) +
        (discs[at] as Disc).size +
        (discs[child] as Disc).size * (1 + (children.length > 8 ? (nth % 3) * 1.6 : 0));
      depth.set(child, out);
      const angle = start + width / 2;
      Object.assign(discs[child] as Disc, {
        x: out * Math.cos(angle),
        y: out * Math.sin(angle),
      });
      start += width;
    }
  }
}

/** Parts two discs that are nearer than they may be; the smaller gives way the more. */
function collide(discs: Disc[], share: number): boolean {
  let moved = false;
  for (let i = 0; i < discs.length; i++) {
    const a = discs[i] as Disc;
    for (let j = i + 1; j < discs.length; j++) {
      const b = discs[j] as Disc;
      const far = a.size + b.size + APART;
      const dx = b.x - a.x;
      if (dx >= far || dx <= -far) continue;
      const dy = b.y - a.y;
      if (dy >= far || dy <= -far) continue;
      const distance = Math.hypot(dx, dy);
      if (distance >= far - 0.5) continue;
      const [ux, uy] = distance
        ? [dx / distance, dy / distance]
        : [Math.cos(i + j), Math.sin(i + j)];
      const by = (far - distance) * share;
      const mine = (b.size * b.size) / (a.size * a.size + b.size * b.size);
      a.x -= ux * by * mine;
      a.y -= uy * by * mine;
      b.x += ux * by * (1 - mine);
      b.y += uy * by * (1 - mine);
      moved = true;
    }
  }
  return moved;
}

/** Draws joined discs together and all of them towards the middle, the more so up and down. */
function relax(discs: Disc[], lines: [number, number][], near: number[][], wide: number): void {
  for (let round = 0; round < ROUNDS; round++) {
    const heat = 1 - round / ROUNDS;
    for (const [i, j] of lines) {
      const [a, b] = [discs[i] as Disc, discs[j] as Disc];
      const distance = Math.hypot(b.x - a.x, b.y - a.y) || 1;
      const [mine, its] = [near[i]?.length ?? 1, near[j]?.length ?? 1];
      const pull =
        (((distance - a.size - b.size - APART) / distance) * heat * 0.7) / Math.min(mine, its);
      // The one with fewer lines does the moving.
      const bias = its / (mine + its);
      a.x += (b.x - a.x) * pull * bias;
      a.y += (b.y - a.y) * pull * bias;
      b.x -= (b.x - a.x) * pull * (1 - bias);
      b.y -= (b.y - a.y) * pull * (1 - bias);
    }
    for (const disc of discs) {
      disc.x *= 1 - (0.02 / (wide * wide)) * heat;
      disc.y *= 1 - 0.02 * heat;
    }
    collide(discs, 0.7);
  }
  for (let round = 0; round < ROUNDS && collide(discs, 1); round++);
}

/** Discs that have come to a round are drawn out sideways, which brings no two nearer. */
function widen(discs: Disc[], aspect: number): void {
  const side = (of: (disc: Disc) => number) =>
    Math.max(...discs.map((disc) => of(disc) + disc.size)) -
    Math.min(...discs.map((disc) => of(disc) - disc.size));
  const by = (aspect * side((disc) => disc.y)) / side((disc) => disc.x);
  for (const disc of discs) disc.x *= Math.max(1, Math.min(by, WIDEST));
}

/** The nodes of each ring at their places, with gaps where the disc's own lines leave it. */
function petalsOf(disc: Disc, towards: Disc[], out: Position[], stretch: number): void {
  let next = 0;
  for (const [ring, { radius, count }] of disc.rings.entries()) {
    const room = Math.floor((2 * Math.PI * radius) / (2 * RADIUS + 2));
    const gaps = Math.max(0, Math.min(towards.length, room - count));
    const slots = count + gaps;
    // Each ring is turned against the one inside it.
    const turn = ((ring % 2) * Math.PI) / Math.max(1, slots);
    const angles = Array.from({ length: slots }, (_, slot) => turn + (slot / slots) * 2 * Math.PI);
    for (const other of towards.slice(0, gaps)) {
      const to = Math.atan2(other.y - disc.y, other.x - disc.x);
      const off = (angle: number) =>
        Math.abs(Math.atan2(Math.sin(angle - to), Math.cos(angle - to)));
      angles.splice(
        angles.reduce(
          (best, angle, at) => (off(angle) < off(angles[best] as number) ? at : best),
          0,
        ),
        1,
      );
    }
    for (const angle of angles.slice(0, count)) {
      out[disc.petals[next++] as number] = {
        x: disc.x + radius * Math.cos(angle) * stretch,
        y: disc.y + radius * Math.sin(angle),
      };
    }
  }
}

/** One part that lines hold together, laid out about its own middle. */
function part(
  nodes: number[],
  near: number[][],
  radius: (node: number) => number,
  aspect: number,
  out: Position[],
): void {
  const degree = (node: number) => near[node]?.length ?? 0;
  /** A node with one neighbour stands around it; of two alone, the later around the earlier. */
  const petal = (node: number) => {
    const [only] = near[node] as number[];
    return degree(node) === 1 && (degree(only as number) > 1 || (only as number) < node);
  };
  const discs: Disc[] = nodes
    .filter((node) => !petal(node))
    .map((node) => {
      const petals = (near[node] as number[]).filter(petal);
      const own = radius(node);
      const widest = Math.max(RADIUS, ...petals.map(radius));
      const rings = ringsOf(petals.length, own, widest);
      const size = rings.length ? (rings.at(-1)?.radius ?? 0) + widest : own;
      return { node, radius: own, size, petals, rings, x: 0, y: 0 };
    });
  const index = new Map(discs.map((disc, at) => [disc.node, at]));
  const joined = discs.map((disc) =>
    (near[disc.node] as number[]).flatMap((other) => index.get(other) ?? []),
  );
  const lines = joined.flatMap((others, at) =>
    others.filter((other) => other > at).map((other): [number, number] => [at, other]),
  );
  if (discs.length > 1) {
    seed(discs, joined);
    relax(discs, lines, joined, aspect);
    widen(discs, aspect);
  }
  // A great star alone is widened to the box; a small one stays round.
  const great = discs.length === 1 && (discs[0]?.petals.length ?? 0) > 30;
  const stretch = great ? Math.max(1, Math.min(aspect, WIDEST)) : 1;
  for (const [at, disc] of discs.entries()) {
    out[disc.node] = { x: disc.x, y: disc.y };
    petalsOf(
      disc,
      (joined[at] as number[]).map((other) => discs[other] as Disc),
      out,
      stretch,
    );
  }
}

/** The parts in rows, the largest first, the whole near the shape of the box. */
function pack(
  parts: number[][],
  out: Position[],
  radius: (node: number) => number,
  aspect: number,
) {
  const boxes = parts.map((nodes) => {
    let [left, right, low, high] = [Infinity, -Infinity, Infinity, -Infinity];
    for (const node of nodes) {
      const { x, y } = out[node] as Position;
      const by = radius(node);
      [left, right] = [Math.min(left, x - by), Math.max(right, x + by)];
      [low, high] = [Math.min(low, y - by), Math.max(high, y + by)];
    }
    return { nodes, left, low, width: right - left, height: high - low };
  });
  boxes.sort((a, b) => b.height - a.height || b.width - a.width);
  const area = boxes.reduce((sum, box) => sum + (box.width + PARTS) * (box.height + PARTS), 0);
  const across = Math.max(Math.sqrt(area * aspect), ...boxes.map((box) => box.width));
  const rows: (typeof boxes)[] = [];
  let used = Number.POSITIVE_INFINITY;
  for (const box of boxes) {
    if (used + box.width > across) {
      rows.push([]);
      used = 0;
    }
    rows.at(-1)?.push(box);
    used += box.width + PARTS;
  }
  let top = 0;
  for (const row of rows) {
    const high = Math.max(...row.map((box) => box.height));
    let left = -row.reduce((sum, box) => sum + box.width + PARTS, -PARTS) / 2;
    for (const box of row) {
      for (const node of box.nodes) {
        const at = out[node] as Position;
        // The graph's `y` goes up the screen: the first row is the upper one.
        out[node] = {
          x: at.x - box.left + left,
          y: at.y - box.low - top - (high + box.height) / 2,
        };
      }
      left += box.width + PARTS;
    }
    top += high + PARTS;
  }
}

/** Positions in the order of the nodes. The same input gives the same positions. */
export function arrangeLarge(
  count: number,
  edges: [number, number][],
  room?: Room,
  radii?: number[],
): Position[] {
  const sets = Array.from({ length: count }, () => new Set<number>());
  for (const [source, target] of edges) {
    if (source === target) continue;
    sets[source]?.add(target);
    sets[target]?.add(source);
  }
  const near = sets.map((set) => [...set]);
  const radius = (node: number) => radii?.[node] ?? RADIUS;
  const aspect = room ? Math.max(0.5, Math.min(3.5, room.width / Math.max(1, room.height))) : 2;
  const out: Position[] = Array.from({ length: count }, () => ({ x: 0, y: 0 }));
  const seen = new Set<number>();
  const parts: number[][] = [];
  for (let first = 0; first < count; first++) {
    if (seen.has(first)) continue;
    const nodes = [first];
    seen.add(first);
    for (let next = 0; next < nodes.length; next++) {
      for (const other of near[nodes[next] as number] as number[]) {
        if (seen.has(other)) continue;
        seen.add(other);
        nodes.push(other);
      }
    }
    parts.push(nodes);
    part(nodes, near, radius, aspect, out);
  }
  pack(parts, out, radius, aspect);
  return out;
}
