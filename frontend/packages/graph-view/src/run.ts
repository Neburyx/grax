/** Runs the layout of a drawing in its worker. Only types are taken in: no layout code comes along. */
import type { Drawing, Position } from './graph.ts';
import type { LayoutRequest, LayoutStep } from './layout.ts';
import { RADIUS, type Room, written } from './spread.ts';

/** How far a layout has got: kept beside the result, so that a new drawing goes on from there. */
export type Arrangement = {
  positions: Map<string, Position>;
  iterations: number;
  settled: boolean;
  /** A new run stopped it: the drawing stays as the reader left it, until it is reset. */
  interrupted?: boolean;
};

export type LayoutWorker = {
  postMessage: (request: LayoutRequest) => void;
  terminate: () => void;
  onmessage: ((event: MessageEvent<LayoutStep>) => void) | null;
  onerror: ((event: ErrorEvent) => void) | null;
};

const layoutWorker = (): LayoutWorker =>
  new Worker(new URL('./layout.worker.ts', import.meta.url), { type: 'module' });

/**
 * Moves `drawing` step by step. `finished` is called once, unless stopped first. Returns what stops
 * the worker, or `null` when none was started: there was nothing to arrange, or it could not be, and
 * then `finished(false)` has already been called.
 */
export function startLayout(
  drawing: Drawing,
  arrangement: Arrangement,
  finished: (ok: boolean) => void,
  create: () => LayoutWorker = layoutWorker,
  /** What the settled drawing is to fill. */
  room?: Room,
): (() => void) | null {
  if (arrangement.settled || arrangement.interrupted || drawing.order < 2) return null;
  let worker: LayoutWorker;
  try {
    worker = create();
  } catch {
    finished(false);
    return null;
  }
  let running = true;
  const stop = () => {
    running = false;
    worker.terminate();
  };

  worker.onmessage = ({ data }) => {
    if (!running) return;
    let at = 0;
    drawing.updateEachNodeAttributes(
      (id, attributes) => {
        const position = data.positions[at++];
        if (!position) return attributes;
        arrangement.positions.set(id, position);
        return Object.assign(attributes, position);
      },
      { attributes: ['x', 'y'] },
    );
    arrangement.iterations = data.done;
    if (!data.final) return;
    arrangement.settled = true;
    stop();
    finished(true);
  };
  worker.onerror = () => {
    if (!running) return;
    stop();
    finished(false);
  };
  worker.postMessage({
    nodes: drawing.mapNodes((id, { x, y }) => ({ id, x, y })),
    edges: drawing.mapEdges((_id, _attributes, source, target): [string, string] => [
      source,
      target,
    ]),
    done: arrangement.iterations,
    ...(room && {
      room: {
        ...room,
        ...written(
          drawing.mapEdges((_id, { label }) => label),
          drawing.mapNodes((_id, { radius }) => radius ?? RADIUS),
        ),
      },
    }),
  });
  return stop;
}
