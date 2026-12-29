import forceAtlas2 from 'graphology-layout-forceatlas2';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { type Colours, type Drawing, mapGraph, seedPosition } from '../src/graph.ts';
import {
  arrange,
  ITERATIONS,
  type LayoutRequest,
  type LayoutStep,
  SETTLED,
  STEP,
} from '../src/layout.ts';
import type { Drawn } from '../src/limits.ts';
import { type Arrangement, type LayoutWorker, startLayout } from '../src/run.ts';
import { SPREAD_MOST } from '../src/spread.ts';

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

/** Two linked pairs, a second edge beside one and a loop, as the page sends them. */
const request = (done = 0): LayoutRequest => ({
  nodes: ['a', 'b', 'c', 'd'].map((id, at) => ({ id, ...seedPosition(at) })),
  edges: [
    ['a', 'c'],
    ['a', 'c'],
    ['b', 'd'],
    ['d', 'd'],
  ],
  done,
});
const stepsOf = (asked: LayoutRequest) => {
  const steps: LayoutStep[] = [];
  arrange(asked, (step) => steps.push(step));
  return steps;
};

type Point = { x: number; y: number };

/** The furthest a node is seen to move between two sets of positions, each fitted to its view. */
function movement(before: Point[], after: Point[]): number {
  const fitted = (points: Point[]) => {
    const xs = points.map(({ x }) => x);
    const ys = points.map(({ y }) => y);
    const [left, right] = [Math.min(...xs), Math.max(...xs)];
    const [low, high] = [Math.min(...ys), Math.max(...ys)];
    const width = Math.max(right - left, high - low);
    return points.map(({ x, y }) => ({
      x: (x - (left + right) / 2) / width,
      y: (y - (low + high) / 2) / width,
    }));
  };
  const from = fitted(before);
  return Math.max(
    ...fitted(after).map(({ x, y }, at) =>
      Math.hypot(x - (from[at]?.x ?? 0), y - (from[at]?.y ?? 0)),
    ),
  );
}

/** Puts an engine of the test's own in place of ForceAtlas2: `shift` says where each node goes. */
function engine(shift: (at: number, was: Point, call: number) => Point) {
  let call = 0;
  return vi.spyOn(forceAtlas2, 'assign').mockImplementation((graph) => {
    call += 1;
    let at = 0;
    graph.updateEachNodeAttributes((_id, was) => ({ ...shift(at++, was as Point, call) }));
  });
}
/** Three corners of a square of 100, the third moving to and fro by `by`: it never comes to rest. */
const restless = (by: number) =>
  engine((at, _was, call) =>
    at === 0 ? { x: 0, y: 0 } : at === 1 ? { x: 100, y: 100 } : { x: 50 + (call % 2) * by, y: 0 },
  );
const corners = (done = 0): LayoutRequest => ({
  nodes: [
    { id: 'a', x: 0, y: 0 },
    { id: 'b', x: 100, y: 100 },
    { id: 'c', x: 50, y: 0 },
  ],
  edges: [],
  done,
});

describe('arrange', () => {
  it('cools with each large step, by what is done alone', () => {
    const assign = restless(10);
    stepsOf(corners(150));
    expect(assign.mock.calls.map(([, options]) => options)).toEqual(
      Array.from({ length: (ITERATIONS - 150) / STEP }, (_, at) => ({
        iterations: STEP,
        settings: {
          barnesHutOptimize: true,
          strongGravityMode: true,
          gravity: 0.05,
          scalingRatio: 10,
          slowDown: (1 + Math.log(3)) * 2 ** (3 + at),
        },
      })),
    );
    expect(STEP).toBe(50);
  });

  it('ends at the budget while something still moves, and marks only the last step', () => {
    restless(10);
    const steps = stepsOf(corners());
    expect(steps.map(({ done }) => done)).toEqual(
      Array.from({ length: ITERATIONS / STEP }, (_, at) => (at + 1) * STEP),
    );
    expect(steps.map(({ final }) => final)).toEqual(steps.map((_, at) => at === steps.length - 1));
  });

  it('goes on from what is done, and no further than the budget', () => {
    restless(10);
    const steps = stepsOf(corners(ITERATIONS - STEP - 1));
    expect(steps.map(({ done, final }) => [done, final])).toEqual([
      [ITERATIONS - 1, false],
      [ITERATIONS, true],
    ]);
    expect(stepsOf(corners(ITERATIONS))).toEqual([]);
  });

  it.each([
    ['stops', 0.4, 1],
    ['goes on', 0.6, ITERATIONS / STEP],
  ])('%s when a step moves %d of a hundred of the width', (_what, by, count) => {
    restless(by);
    expect(stepsOf(corners())).toHaveLength(count);
  });

  it('sees no movement in a shift and growth of the whole drawing', () => {
    engine((_at, { x, y }) => ({ x: 3 * x + 500, y: 3 * y - 70 }));
    expect(stepsOf(corners()).map(({ done, final }) => [done, final])).toEqual([[STEP, true]]);
  });

  it('stops at the first step that holds still', () => {
    const steps = stepsOf(request());
    const places = [request().nodes, ...steps.map(({ positions }) => positions)];
    const moves = steps.map((_, at) => movement(places[at] as Point[], places[at + 1] as Point[]));
    expect(steps.length).toBeGreaterThan(2);
    expect(steps.at(-1)?.done).toBeLessThan(ITERATIONS);
    expect(moves.map((move) => move < SETTLED)).toEqual(
      moves.map((_, at) => at === moves.length - 1),
    );
    expect(SETTLED).toBe(0.005);
  });

  it('gives finite positions in the order asked, the same every time, drawn by the edges', () => {
    const chance = vi.spyOn(Math, 'random');
    const last = stepsOf(request()).at(-1) as LayoutStep;
    expect(stepsOf(request()).at(-1)).toEqual(last);
    expect(chance).not.toHaveBeenCalled();
    expect(last.positions).toHaveLength(4);
    expect(last.positions.flatMap(({ x, y }) => [x, y]).every(Number.isFinite)).toBe(true);
    const between = (a: number, b: number) => {
      const [p, q] = [last.positions[a], last.positions[b]] as const;
      return Math.hypot((p?.x ?? 0) - (q?.x ?? 0), (p?.y ?? 0) - (q?.y ?? 0));
    };
    // `a` and `c`, `b` and `d` are linked.
    expect(Math.max(between(0, 2), between(1, 3))).toBeLessThan(
      Math.min(between(0, 1), between(0, 3), between(2, 1), between(2, 3)),
    );
  });
});

type Pair = [source: number, target: number];

/** A ring through every node, seeded random pairs, then 50 edges twice over and 50 loops. */
function large(order: number): Pair[] {
  let state = 1;
  const next = () => {
    state = (state * 48_271) % 2_147_483_647;
    return state % order;
  };
  const ring = Array.from({ length: order }, (_, at): Pair => [at, (at + 1) % order]);
  const random = Array.from({ length: 1_900 }, (): Pair => [next(), next()]);
  const loops = Array.from({ length: 50 }, (): Pair => {
    const at = next();
    return [at, at];
  });
  return [...ring, ...random, ...ring.slice(0, 50), ...loops];
}

const times = <T>(count: number, of: (at: number) => T) =>
  Array.from({ length: count }, (_, at) => of(at));

describe('arrange, on shapes that are hard on a layout', () => {
  it.each<[string, number, Pair[]]>([
    ['a star', 101, times(100, (at) => [0, at + 1])],
    ['separate parts', 90, times(60, (at) => [at - (at % 2), at - (at % 2) + 1])],
    ['self-loops only', 50, times(50, (at) => [at, at])],
    ['many parallel edges', 3, times(300, (at) => (at % 2 ? [0, 1] : [1, 0]))],
    ['1,000 nodes and 3,000 relationships', 1_000, large(1_000)],
  ])('brings %s to rest, finite and apart', (_name, order, pairs) => {
    const steps = stepsOf({
      nodes: times(order, (at) => ({ id: `${at}`, ...seedPosition(at) })),
      edges: pairs.map(([source, target]) => [`${source}`, `${target}`]),
      done: 0,
    });
    const [previous, step] = steps.slice(-2) as [LayoutStep, LayoutStep];
    const last = step ?? (previous as LayoutStep);
    // A large drawing is arranged in one step.
    if (order > SPREAD_MOST) expect(steps).toHaveLength(1);
    else {
      expect(last.done).toBeLessThan(ITERATIONS);
      expect(movement(previous.positions, last.positions)).toBeLessThan(SETTLED);
    }
    const at = last.positions;
    expect(at).toHaveLength(order);
    expect(at.flatMap(({ x, y }) => [x, y]).every(Number.isFinite)).toBe(true);
    let nearest = Number.POSITIVE_INFINITY;
    let furthest = 0;
    for (const [i, a] of at.entries()) {
      for (const b of at.slice(i + 1)) {
        const apart = Math.hypot(a.x - b.x, a.y - b.y);
        nearest = Math.min(nearest, apart);
        furthest = Math.max(furthest, apart);
      }
    }
    // No two in one place, as seen with the whole drawing in view.
    expect(nearest / furthest).toBeGreaterThan(1e-4);
  });
});

describe('layout.worker', () => {
  it('answers a request with its steps', async () => {
    const posted: LayoutStep[] = [];
    const scope = {
      postMessage: (step: LayoutStep) => posted.push(step),
      onmessage: null as ((event: { data: LayoutRequest }) => void) | null,
    };
    vi.stubGlobal('self', scope);
    await import('../src/layout.worker.ts');
    scope.onmessage?.({ data: request() });
    expect(posted).toEqual(stepsOf(request()));
  });
});

const colours: Colours = { label: () => 'c', placeholder: 'p', edge: 'e' };
const drawing = (ids: string[], kept?: Arrangement['positions']): Drawing => {
  const drawn: Drawn = {
    nodes: ids.map((id) => ({ id, entity: null, caption: id })),
    edges:
      ids.length < 2
        ? []
        : [{ id: '1', source: 'b', target: 'a', entity: null, caption: '1', arrow: false }],
    leftOutNodes: 0,
    leftOutEdges: 0,
    pathsOnly: false,
    labels: new Map(),
    types: new Map(),
  };
  return mapGraph(drawn, colours, kept);
};
const arrangement = (): Arrangement => ({ positions: new Map(), iterations: 0, settled: false });

/** A worker that does nothing until a test speaks for it. */
function fake() {
  const worker = {
    postMessage: vi.fn(),
    terminate: vi.fn(),
    onmessage: null as LayoutWorker['onmessage'],
    onerror: null as LayoutWorker['onerror'],
  };
  return {
    worker,
    create: vi.fn(() => worker),
    say: (step: LayoutStep) => worker.onmessage?.({ data: step } as MessageEvent<LayoutStep>),
    breakDown: () => worker.onerror?.(new Event('error') as ErrorEvent),
  };
}
const positions = (from: number) => [
  { x: from, y: from + 1 },
  { x: from + 2, y: from + 3 },
];
const where = (graph: Drawing) => graph.mapNodes((_id, { x, y }) => ({ x, y }));

describe('startLayout', () => {
  it('asks for the drawing as it is, moves it by each step, and keeps what it got', () => {
    const graph = drawing(['a', 'b']);
    const kept = arrangement();
    const { worker, create, say } = fake();
    const finished = vi.fn();
    const moved = vi.fn();
    graph.on('eachNodeAttributesUpdated', moved);
    expect(startLayout(graph, kept, finished, create)).toBeTypeOf('function');
    const sent = worker.postMessage.mock.calls[0]?.[0] as LayoutRequest;
    expect(structuredClone(sent)).toEqual({
      nodes: [
        { id: 'a', ...seedPosition(0) },
        { id: 'b', ...seedPosition(1) },
      ],
      edges: [['b', 'a']],
      done: 0,
    });

    say({ positions: positions(10), done: 50, final: false });
    expect(where(graph)).toEqual(positions(10));
    expect([...kept.positions]).toEqual([
      ['a', positions(10)[0]],
      ['b', positions(10)[1]],
    ]);
    expect([kept.iterations, kept.settled, moved.mock.calls.length]).toEqual([50, false, 1]);
    expect(graph.getNodeAttribute('a', 'label')).toBe('a');
    expect(finished).not.toHaveBeenCalled();
    expect(worker.terminate).not.toHaveBeenCalled();

    say({ positions: positions(20), done: 100, final: true });
    expect(where(graph)).toEqual(positions(20));
    expect([kept.iterations, kept.settled]).toEqual([100, true]);
    expect(worker.terminate).toHaveBeenCalledTimes(1);
    expect(finished.mock.calls).toEqual([[true]]);
  });

  it('stops the worker, hears nothing after, and a new drawing goes on from there', () => {
    const kept = arrangement();
    const first = fake();
    const finished = vi.fn();
    const graph = drawing(['a', 'b']);
    const stop = startLayout(graph, kept, finished, first.create);
    first.say({ positions: positions(10), done: 50, final: false });
    stop?.();
    expect(first.worker.terminate).toHaveBeenCalledTimes(1);
    first.say({ positions: positions(20), done: 100, final: true });
    first.breakDown();
    expect(where(graph)).toEqual(positions(10));
    expect([kept.iterations, kept.settled]).toEqual([50, false]);
    expect(finished).not.toHaveBeenCalled();

    const again = drawing(['a', 'b'], kept.positions);
    expect(where(again)).toEqual(positions(10));
    const second = fake();
    startLayout(again, kept, finished, second.create);
    expect(second.worker.postMessage.mock.calls[0]?.[0]).toMatchObject({
      nodes: [{ id: 'a', ...positions(10)[0] }, { id: 'b' }],
      done: 50,
    });
  });

  /** A worker that has the whole layout ready, to be heard one step at a time. */
  function real() {
    const made = fake();
    const steps: LayoutStep[] = [];
    made.worker.postMessage.mockImplementation((asked: LayoutRequest) => {
      steps.push(...stepsOf(structuredClone(asked)));
    });
    return { ...made, steps, hear: (count = steps.length) => steps.splice(0, count).map(made.say) };
  }

  it('ends a stopped and resumed layout exactly where an unbroken one ends', () => {
    const whole = drawing(['a', 'b', 'c', 'd']);
    const unbroken = real();
    const all = arrangement();
    startLayout(whole, all, vi.fn(), unbroken.create);
    expect(unbroken.steps.length).toBeGreaterThan(2);
    unbroken.hear();

    const kept = arrangement();
    const first = real();
    const stop = startLayout(drawing(['a', 'b', 'c', 'd']), kept, vi.fn(), first.create);
    first.hear(1);
    stop?.();
    const resumed = drawing(['a', 'b', 'c', 'd'], kept.positions);
    const second = real();
    startLayout(resumed, kept, vi.fn(), second.create);
    second.hear();
    expect([kept.iterations, kept.settled]).toEqual([all.iterations, true]);
    expect(where(resumed)).toEqual(where(whole));
  });

  it('lets a stopped layout change nothing while another runs', () => {
    const old = drawing(['a', 'b']);
    const keptOld = arrangement();
    const first = fake();
    const stop = startLayout(old, keptOld, vi.fn(), first.create);
    const graph = drawing(['a', 'b']);
    const kept = arrangement();
    const second = fake();
    const finished = vi.fn();
    stop?.();
    startLayout(graph, kept, finished, second.create);
    second.say({ positions: positions(10), done: 50, final: false });
    const before = where(old);
    first.say({ positions: positions(20), done: ITERATIONS, final: true });
    expect([where(old), where(graph)]).toEqual([before, positions(10)]);
    expect([keptOld.positions.size, keptOld.settled]).toEqual([0, false]);
    expect([kept.iterations, kept.settled]).toEqual([50, false]);
    expect(finished).not.toHaveBeenCalled();
    expect(second.worker.terminate).not.toHaveBeenCalled();
  });

  it('says so when no worker can be made', () => {
    const graph = drawing(['a', 'b']);
    const kept = arrangement();
    const finished = vi.fn();
    const stop = startLayout(graph, kept, finished, () => {
      throw new Error('refused');
    });
    expect(stop).toBeNull();
    expect(finished.mock.calls).toEqual([[false]]);
    expect([kept.iterations, kept.settled]).toEqual([0, false]);
  });

  it('starts no worker for a settled drawing or for fewer than two nodes', () => {
    const { create } = fake();
    const settled = { ...arrangement(), settled: true };
    expect(startLayout(drawing(['a', 'b']), settled, vi.fn(), create)).toBeNull();
    expect(startLayout(drawing(['a']), arrangement(), vi.fn(), create)).toBeNull();
    expect(startLayout(drawing([]), arrangement(), vi.fn(), create)).toBeNull();
    expect(create).not.toHaveBeenCalled();
  });

  it('ends a worker that fails, leaving the drawing where it was', () => {
    const graph = drawing(['a', 'b']);
    const kept = arrangement();
    const { worker, create, breakDown } = fake();
    const finished = vi.fn();
    startLayout(graph, kept, finished, create);
    const before = where(graph);
    breakDown();
    breakDown();
    expect(worker.terminate).toHaveBeenCalledTimes(1);
    expect(finished.mock.calls).toEqual([[false]]);
    expect(where(graph)).toEqual(before);
    expect(kept.settled).toBe(false);
  });

  it('loads its worker from the file beside it, as a module', () => {
    const made: unknown[][] = [];
    vi.stubGlobal(
      'Worker',
      class {
        postMessage = () => {};
        terminate = () => {};
        constructor(...args: unknown[]) {
          made.push(args);
        }
      },
    );
    startLayout(drawing(['a', 'b']), arrangement(), vi.fn());
    expect(made).toEqual([[expect.any(URL), { type: 'module' }]]);
    expect(String(made[0]?.[0])).toMatch(/\/src\/layout\.worker\.ts$/);
  });
});
