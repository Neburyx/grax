import { describe, expect, it } from 'vitest';
import { type Position, seedPosition } from '../src/graph.ts';
import { arrange, ITERATIONS, type LayoutStep } from '../src/layout.ts';
import { apart, RADIUS, SPREAD_MOST, spread, written } from '../src/spread.ts';

type Edges = [number, number][];
const seeds = (count: number) => Array.from({ length: count }, (_, at) => seedPosition(at));
const chain = (count: number): Edges => Array.from({ length: count - 1 }, (_, at) => [at, at + 1]);
const star = (count: number): Edges => Array.from({ length: count - 1 }, (_, at) => [0, at + 1]);

/** The least distance between two of the points. */
const nearest = (points: Position[]) =>
  Math.min(
    ...points.flatMap((a, at) => points.slice(at + 1).map((b) => Math.hypot(b.x - a.x, b.y - a.y))),
  );
const room = (edges: Edges, width = 900, height = 500) => ({
  width,
  height,
  ...written(edges.map(() => 'KNOWS')),
});

describe('nodes spread into their room', () => {
  it.each([
    ['25 in a chain', 25, chain(25)],
    ['100 in a chain', 100, chain(100)],
    ['a star of 30', 30, star(30)],
    ['40 with no line', 40, []],
  ])('lie on one another nowhere: %s', (_what, count, edges) => {
    const placed = spread(seeds(count), edges, room(edges));
    expect(placed).toHaveLength(count);
    expect(nearest(placed)).toBeGreaterThan(2 * RADIUS - 1);
  });

  it('part two that began in one place, and are placed the same each time', () => {
    const edges = chain(12);
    const from = seeds(12).map((at, index) =>
      index === 1 ? { x: 10 * Math.sqrt(0.5), y: 0 } : at,
    );
    const before = structuredClone(from);
    const once = spread(from, edges, room(edges));
    expect(spread(from, edges, room(edges))).toEqual(once);
    expect(from).toEqual(before);
    expect(nearest(once)).toBeGreaterThan(2 * RADIUS - 1);
  });

  it('keep a few nodes near each other, and do not stretch them across the box', () => {
    for (const count of [2, 5]) {
      const edges = chain(count);
      const placed = spread(seeds(count), edges, room(edges, 1_600, 900));
      const longest = Math.max(
        ...edges.map(([a, b]) => {
          const [from, to] = [placed[a], placed[b]] as [Position, Position];
          return Math.hypot(to.x - from.x, to.y - from.y);
        }),
      );
      expect(longest).toBeGreaterThan(2 * RADIUS);
      expect(longest).toBeLessThanOrEqual(260);
    }
  });

  it('look at only so many pairs, where the room cannot hold them', () => {
    const real = Math.hypot;
    let looks = 0;
    Math.hypot = (...values: number[]) => {
      looks++;
      return real(...values);
    };
    try {
      spread(seeds(SPREAD_MOST), [], room([], 600, 100));
    } finally {
      Math.hypot = real;
    }
    expect(looks).toBeLessThan(4_000_000);
  });

  it('are left where the layout has them when there are too many', () => {
    const settled = (count: number) => {
      const nodes = seeds(count).map((at, index) => ({ id: `${index}`, ...at }));
      let last: LayoutStep | undefined;
      arrange({ nodes, edges: [], done: ITERATIONS, room: room([]) }, (step) => {
        last = step;
      });
      return last?.positions;
    };
    expect(settled(SPREAD_MOST + 1)).toEqual(seeds(SPREAD_MOST + 1));
    expect(settled(SPREAD_MOST)).not.toEqual(seeds(SPREAD_MOST));
  });
});

describe('circles that have grown', () => {
  const at = [
    { x: 0, y: 0 },
    { x: 30, y: 0 },
    { x: 500, y: 0 },
  ];

  it('are parted from one another, and no other is moved', () => {
    const [a, b, c] = apart(at, [50, 28, 28], new Set()) as [Position, Position, Position];
    expect(Math.hypot(b.x - a.x, b.y - a.y)).toBeGreaterThan(50 + 28);
    expect(c).toEqual(at[2]);
  });

  it('leave a placed node where it is, and two placed ones as they are', () => {
    const [a, b] = apart(at, [50, 28, 28], new Set([0])) as [Position, Position];
    expect(a).toEqual(at[0]);
    expect(b.x).toBeGreaterThan(50 + 28);
    expect(apart(at, [50, 28, 28], new Set([0, 1]))).toEqual(at);
  });
});
