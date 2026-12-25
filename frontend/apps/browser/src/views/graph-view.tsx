/** A result as a drawing. The drawing library and the layout are asked for when one is shown. */
import {
  type Arrangement,
  buildGraph,
  type Caption,
  type Colours,
  type Drawn,
  drawnGraph,
  hasEntity,
  loadDrawing,
  loadLayout,
} from '@grax/graph-view';
import { useEffect, useRef, useState } from 'react';
import type { Table } from '../format/json.ts';
import { bounded, pieces } from '../format/text.ts';
import { subscribe } from '../state/theme.ts';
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
export function graphOf({ rows }: Table, count: number): Drawn {
  const drawn = drawnGraph(buildGraph(rows, count), caption);
  const escaped = <T extends { id: string; entity: unknown; caption: string }>(each: T): T =>
    each.entity ? each : { ...each, caption: drawnText(each.id) };
  return { ...drawn, nodes: drawn.nodes.map(escaped), edges: drawn.edges.map(escaped) };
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
/** Of each layout that is running, what stops it. */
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

/** Stops every layout: each drawing keeps where it had got to. */
export function stopLayout(): void {
  for (const stop of running) stop();
}

/** Asks before anything of the library is built, and gives the context straight back. */
function hasWebGL2(): boolean {
  const context = document.createElement('canvas').getContext('webgl2');
  context?.getExtension('WEBGL_lose_context')?.loseContext();
  return context !== null;
}

/** After the next frame has been shown: what was said before is on screen. */
const painted = () => new Promise<void>((done) => requestAnimationFrame(() => setTimeout(done, 0)));

export function GraphView({ id, table, count }: { id: number; table: Table; count: number }) {
  const stage = useRef<HTMLDivElement>(null);
  const [name, setName] = useState<string>();
  const [broken, setBroken] = useState<string>();
  const [arranging, setArranging] = useState(false);
  const [unarranged, setUnarranged] = useState(false);

  useEffect(() => {
    let gone = false;
    let release = () => {};
    const make = async () => {
      if (!hasWebGL2()) return setBroken(NO_WEBGL);
      const [{ draw }, { startLayout }] = await Promise.all([loadDrawing(), loadLayout()]);
      // A very large result holds the page while its graph is built: the wait is said first.
      await painted();
      const container = stage.current;
      if (gone || !container) return;
      const drawn = graphs.get(table) ?? graphOf(table, count);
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
      let halt = () => {};
      const view = draw(container, drawn, paint, arrangement.positions, () => {
        release();
        setBroken(LOST);
      });
      const unsubscribe = subscribe(view.repaint);
      release = () => {
        halt();
        unsubscribe();
        view.kill();
      };
      setName(named(drawn));
      const stop = startLayout(view.drawing, arrangement, (ok) => {
        running.delete(halt);
        setArranging(false);
        setUnarranged(!ok);
      });
      if (!stop) return;
      halt = () => {
        stop();
        running.delete(halt);
        setArranging(false);
      };
      running.add(halt);
      setArranging(true);
    };
    make().catch(() => {
      release();
      if (!gone) setBroken(FAILED);
    });
    return () => {
      gone = true;
      release();
    };
  }, [table, count]);

  const says = !name
    ? 'Preparing the drawing.'
    : arranging
      ? 'Arranging'
      : unarranged && UNARRANGED;
  return (
    <section className="graph" aria-label={`Graph of result ${id}`}>
      {broken ? (
        <p className="graph-broken">{broken}</p>
      ) : (
        <>
          <div
            ref={stage}
            className="graph-stage"
            {...(name && { role: 'img', 'aria-label': name })}
          />
          {says && <p className="graph-says">{says}</p>}
        </>
      )}
    </section>
  );
}
