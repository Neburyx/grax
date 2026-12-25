/** A result as a drawing. The drawing library and the layout are asked for when one is shown. */
import {
  type Arrangement,
  buildGraph,
  type CameraState,
  type Caption,
  type Colours,
  type Drawn,
  drawnGraph,
  type Graph,
  graphSteps,
  hasEntity,
  loadDrawing,
  loadLayout,
  type View,
} from '@grax/graph-view';
import { type RefObject, useEffect, useLayoutEffect, useRef, useState } from 'react';
import type { Table } from '../format/json.ts';
import { bounded, pieces } from '../format/text.ts';
import { subscribe } from '../state/theme.ts';
import { join, type Seat, type State } from './graph-live.ts';
import '../styles/graph.css';

/** A caption on the canvas is no longer than this. */
const CAPTION = 40;
/** The labels that have a colour of their own; any after them is grey. */
const COLOURS = 6;

export const NO_WEBGL =
  'The drawing is not available: this browser gives the page no WebGL 2. The Table view holds the same information.';
export const FAILED = 'The drawing could not be made. The Table view holds the same information.';
export const LOST =
  'The drawing was lost: the browser took back its graphics context. The Table view holds the same information.';
export const UNARRANGED = 'The drawing could not be arranged.';
export const WAITING = 'Not drawn: only 3 drawings are kept at once.';
export const STOPPED = 'Not drawn: a new run stopped the drawing.';

/** How long the model of a very large result is built before the page has its turn. */
const SLICE = 50;

/** Text of the database as the canvas may show it: controls as their escapes, and not long. */
export function drawnText(text: string): string {
  const head = bounded(text, CAPTION);
  const escaped = pieces(head.shown)
    .map((piece) => piece.text)
    .join('')
    .replaceAll('\n', '\\u000A');
  if (head.more === 0 && escaped.length <= CAPTION) return escaped;
  return `${bounded(escaped, CAPTION - 1).shown}…`;
}

export const caption: Caption = ({ id, props }) => {
  const name = props.get('name');
  return drawnText(typeof name === 'string' && name.trim() !== '' ? name : id);
};

/** A placeholder's caption, a node's or an edge's, is its id: the database's text like any other. */
function captioned(graph: Graph): Drawn {
  const drawn = drawnGraph(graph, caption);
  const escaped = <T extends { id: string; entity: unknown; caption: string }>(each: T): T =>
    each.entity ? each : { ...each, caption: drawnText(each.id) };
  return { ...drawn, nodes: drawn.nodes.map(escaped), edges: drawn.edges.map(escaped) };
}

export const graphOf = ({ rows }: Table, count: number): Drawn =>
  captioned(buildGraph(rows, count));

/**
 * The same, in slices, between which the page does what is asked of it. Nothing comes of it once
 * `stopped` is aborted.
 */
export async function graphInSlices(
  { rows }: Table,
  count: number,
  stopped: AbortSignal,
  now = () => performance.now(),
): Promise<Drawn | undefined> {
  let began = now();
  const steps = graphSteps(rows, count, () => now() - began >= SLICE);
  while (!stopped.aborted) {
    const step = steps.next();
    if (step.done) return captioned(step.value);
    await new Promise((turn) => setTimeout(turn, 0));
    began = now();
  }
}

/** By a node's first label, in the order the labels first appear. */
export function colours(token: (name: string) => string): Colours {
  const given = new Map<string, string>();
  const grey = token('--graph-n0');
  return {
    label(label) {
      if (label === undefined) return grey;
      let colour = given.get(label);
      if (!colour) {
        colour = given.size < COLOURS ? token(`--graph-n${given.size + 1}`) : grey;
        given.set(label, colour);
      }
      return colour;
    },
    placeholder: grey,
    edge: token('--graph-edge'),
  };
}

const counted = (count: number, one: string) =>
  `${count.toLocaleString('en-US')} ${count === 1 ? one : `${one}s`}`;

export const named = ({ nodes, edges }: Drawn) =>
  `Graph of ${counted(nodes.length, 'node')} and ${counted(edges.length, 'relationship')}. The Table view holds the same information.`;

/** Each is looked for or made once for a finished result, and lasts as long as its table. */
const found = new WeakMap<Table, boolean>();
const graphs = new WeakMap<Table, Drawn>();
const arrangements = new WeakMap<Table, Arrangement>();
const cameras = new WeakMap<Table, CameraState>();
/** Of each drawing that is being prepared or arranged, what stops that. */
const running = new Set<() => void>();

/** Whether the first `count` rows of an ended result have anything to draw. */
export function offersGraph(table: Table, count: number): boolean {
  let has = found.get(table);
  if (has === undefined) {
    has = hasEntity(table.rows, count);
    found.set(table, has);
  }
  return has;
}

/** Stops every preparation, and every layout: its drawing keeps where it had got to. */
export function stopLayout(): void {
  for (const stop of running) stop();
}

/** A browser that gave a context once is not asked again: each asking makes one. */
let webgl2 = false;

/** Asks before anything of the library is built, and gives the context straight back. */
function hasWebGL2(): boolean {
  if (webgl2) return true;
  const context = document.createElement('canvas').getContext('webgl2');
  context?.getExtension('WEBGL_lose_context')?.loseContext();
  webgl2 = context !== null;
  return webgl2;
}

/** After the next frame has been shown: what was said before is on screen. */
const painted = () => new Promise<void>((done) => requestAnimationFrame(() => setTimeout(done, 0)));

/** What stands where a drawing is not. The button may go by itself, when a seat comes free. */
function Rest({ id, state, box, onDraw }: RestProps) {
  const button = useRef<HTMLButtonElement>(null);
  useLayoutEffect(() => {
    const element = button.current;
    return () => {
      // Not scrolled to: it may go because it was scrolled away from.
      if (document.activeElement === element) box.current?.focus({ preventScroll: true });
    };
  }, [box]);
  const words = state === 'lost' ? 'Draw again' : 'Draw';
  return (
    <div className="graph-rest">
      <p>{state === 'waiting' ? WAITING : state === 'stopped' ? STOPPED : LOST}</p>
      <button ref={button} type="button" aria-label={`${words}: result ${id}`} onClick={onDraw}>
        {words}
      </button>
    </div>
  );
}

interface RestProps {
  id: number;
  state: State;
  box: RefObject<HTMLElement | null>;
  onDraw: () => void;
}

export function GraphView({ id, table, count }: { id: number; table: Table; count: number }) {
  const box = useRef<HTMLElement>(null);
  const stage = useRef<HTMLDivElement>(null);
  const seat = useRef<Seat>(undefined);
  const [state, setState] = useState<State>('off');
  const [name, setName] = useState<string>();
  const [broken, setBroken] = useState<string>();
  const [arranging, setArranging] = useState(false);
  const [unarranged, setUnarranged] = useState(false);

  useEffect(() => {
    const section = box.current;
    if (!section) return;

    /** Draws, and returns what gives it all back. */
    const start = () => {
      const stopped = new AbortController();
      /** Set once there is a drawing. */
      let view: View | undefined;
      let unsubscribe = () => {};
      let halt: (() => void) | null = null;
      const onRun = () => {
        if (!view) return mine.stopped();
        halt?.();
        running.delete(onRun);
        setArranging(false);
      };
      const release = () => {
        stopped.abort();
        running.delete(onRun);
        halt?.();
        unsubscribe();
        if (view) {
          cameras.set(table, view.camera());
          view.kill();
        }
        setName(undefined);
        setArranging(false);
      };
      const cannot = (why: string) => {
        setBroken(why);
        mine.leave();
      };

      const make = async () => {
        if (!hasWebGL2()) return cannot(NO_WEBGL);
        const [{ draw }, { startLayout }] = await Promise.all([loadDrawing(), loadLayout()]);
        // A very large result takes a while: the wait is said first.
        await painted();
        if (stopped.signal.aborted) return;
        const drawn = graphs.get(table) ?? (await graphInSlices(table, count, stopped.signal));
        const container = stage.current;
        if (!drawn || stopped.signal.aborted || !container) return;
        graphs.set(table, drawn);
        const arrangement = arrangements.get(table) ?? {
          positions: new Map(),
          iterations: 0,
          settled: false,
        };
        arrangements.set(table, arrangement);
        const paint = () => {
          const style = getComputedStyle(container);
          const token = (property: string) => style.getPropertyValue(property).trim();
          return {
            colours: colours(token),
            canvas: token('--graph-canvas'),
            text: token('--text'),
          };
        };
        view = draw(
          container,
          drawn,
          paint,
          arrangement.positions,
          () => mine.lost(),
          cameras.get(table),
        );
        unsubscribe = subscribe(view.repaint);
        setName(named(drawn));
        setUnarranged(false);
        halt = startLayout(view.drawing, arrangement, (ok) => {
          running.delete(onRun);
          setArranging(false);
          setUnarranged(!ok);
        });
        if (halt) setArranging(true);
        else running.delete(onRun);
      };

      running.add(onRun);
      make().catch(() => {
        // A drawing that was given up meanwhile has nothing to say.
        if (!stopped.signal.aborted) cannot(FAILED);
      });
      return release;
    };

    const mine = join(start, setState);
    seat.current = mine;
    const sight = new IntersectionObserver((entries) => {
      mine.seen(entries.at(-1)?.isIntersecting === true);
    });
    sight.observe(section);
    return () => {
      sight.disconnect();
      mine.leave();
    };
  }, [table, count]);

  const says = !name
    ? 'Preparing the drawing.'
    : arranging
      ? 'Arranging'
      : unarranged && UNARRANGED;
  return (
    <section ref={box} tabIndex={-1} className="graph" aria-label={`Graph of result ${id}`}>
      {broken ? (
        <p className="graph-broken">{broken}</p>
      ) : (
        <>
          <div
            ref={stage}
            className="graph-stage"
            {...(name && { role: 'img', 'aria-label': name })}
          />
          {state === 'live' && says && <p className="graph-says">{says}</p>}
          {state !== 'live' && state !== 'off' && (
            <Rest id={id} state={state} box={box} onDraw={() => seat.current?.press()} />
          )}
        </>
      )}
    </section>
  );
}
