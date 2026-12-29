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
  type Marked,
  type Picked,
  roomOf,
  type Styled,
  type View,
} from '@grax/graph-view';
import type { Cell } from '@grax/wire';
import {
  type KeyboardEvent,
  type ReactNode,
  type RefObject,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from 'react';
import { cellJson, type Table } from '../format/json.ts';
import { bounded, pieces } from '../format/text.ts';
import { cellText } from '../format/value.ts';
import { middle } from '../shorten.ts';
import { type Kind, labelSlot, type Styles, styles } from '../state/label-colours.ts';
import { highlighting, physics } from '../state/switches.ts';
import { subscribe } from '../state/theme.ts';
import { type Chosen, GraphDetails } from './graph-details.tsx';
import { goneOf, type Hidden, hanging, hiddenCount, hide, NOTHING, only } from './graph-hide.ts';
import { GraphLegend, type LegendEntry } from './graph-legend.tsx';
import { join, type Seat, type State } from './graph-live.ts';
import { GraphMenu, type Item } from './graph-menu.tsx';
import { Icon, type IconName } from './icon.tsx';
import { MOST_PROPERTIES, SIZES, StylePanel, useStyles } from './style-panel.tsx';
import '../styles/graph.css';

/** A caption on the canvas is no longer than this, and a name shown on hover than that. */
const CAPTION = 40;
const WHOLE_NAME = 1_000;

export const NO_WEBGL =
  'The drawing is not available: this browser gives the page no WebGL 2. The Table view holds the same information.';
export const FAILED = 'The drawing could not be made. The Table view holds the same information.';
export const LOST =
  'The drawing was lost: the browser took back its graphics context. The Table view holds the same information.';
export const UNARRANGED = 'The drawing could not be arranged.';
export const NOT_COPIED = 'The browser did not allow copying.';
export const WAITING = 'Not drawn: only 3 drawings are kept at once.';
export const STOPPED = 'Not drawn: a new run stopped the drawing.';
export const PATHS_ONLY =
  'This result has paths but none of their nodes. Return the nodes too, to see their labels and names.';

/** How much one press zooms, and how much of the drawing it moves over. */
const ZOOM = 1.5;
const PAN = 0.2;

/** The box of buttons on a drawing, each with its picture and the keys that do the same. */
const CONTROLS: { name: string; keys: string[]; icon: IconName; act: (view: View) => void }[] = [
  { name: 'Zoom in', keys: ['+', '='], icon: 'plus', act: (view) => view.zoom(1 / ZOOM) },
  { name: 'Zoom out', keys: ['-'], icon: 'minus', act: (view) => view.zoom(ZOOM) },
  { name: 'Fit to view', keys: ['0'], icon: 'fit', act: (view) => view.fit() },
];

const WHOLE = 'The whole graph is in view';
const RESET = 'Reset the drawing';
const UNCHANGED = 'Nothing has been changed';
const HIGHLIGHT = 'Highlight connections';
const PHYSICS = 'Move nearby nodes';
const FILL = 'Fill the window';
const LEAVE = 'Leave the full window';

/** Makes all of the page but `element` and what holds it inert, and returns what undoes that. */
function alone(element: Element): () => void {
  const made: Element[] = [];
  const watched: MutationObserver[] = [];
  for (
    let each = element;
    each !== document.body && each.parentElement;
    each = each.parentElement
  ) {
    const open = each;
    const shut = (other: Node) => {
      if (!(other instanceof Element) || other === open || other.hasAttribute('inert')) return;
      // A menu or a panel of the drawing's own lies over it.
      if (other.hasAttribute('data-graph-over')) return;
      other.setAttribute('inert', '');
      made.push(other);
    };
    for (const other of each.parentElement.children) shut(other);
    const later = new MutationObserver((changes) => {
      for (const { addedNodes } of changes) for (const other of addedNodes) shut(other);
    });
    later.observe(each.parentElement, { childList: true });
    watched.push(later);
  }
  return () => {
    for (const each of watched) each.disconnect();
    for (const other of made) other.removeAttribute('inert');
  };
}

/** How far Alt and an arrow move the chosen node, in pixels, and with Shift. */
const STEP = 8;
const STRIDE = 32;
const NUDGES = new Map<string, [right: number, down: number, to: string]>([
  ['ArrowLeft', [-1, 0, 'left']],
  ['ArrowRight', [1, 0, 'right']],
  ['ArrowUp', [0, -1, 'up']],
  ['ArrowDown', [0, 1, 'down']],
]);

/** What a key does on the focused drawing: the buttons' keys, and the arrows move it. */
const KEYS = new Map<string, (view: View) => void>([
  ...CONTROLS.flatMap(({ keys, act }) => keys.map((key) => [key, act] as const)),
  ['ArrowLeft', (view) => view.pan(-PAN, 0)],
  ['ArrowRight', (view) => view.pan(PAN, 0)],
  ['ArrowUp', (view) => view.pan(0, -PAN)],
  ['ArrowDown', (view) => view.pan(0, PAN)],
]);

/** How long the model of a very large result is built before the page has its turn. */
const SLICE = 50;

/** Text of the database as the canvas may show it: controls as their escapes, and not long. */
export function drawnText(text: string, most = CAPTION): string {
  const head = bounded(text, most);
  const escaped = pieces(head.shown)
    .map((piece) => piece.text)
    .join('')
    .replaceAll('\n', '\\u000A');
  if (head.more === 0 && escaped.length <= most) return escaped;
  return `${bounded(escaped, most - 1).shown}…`;
}

/** A name as it is shown on hover: whole, and a very long one as its start and its end. */
const hovered = (text: string) => drawnText(middle(text, WHOLE_NAME), 6 * WHOLE_NAME);

/** A node's name, else its id; a relationship's type. */
export const caption: Caption = (entity) => {
  if (entity.type === 'edge') return drawnText(entity.relationshipType);
  const name = entity.props.get('name');
  return drawnText(typeof name === 'string' && name.trim() !== '' ? name : entity.id);
};

/** By a node's first label, in the order the labels first appear. */
export function legendOf({ nodes }: Pick<Drawn, 'nodes'>) {
  const entries = new Map<string | undefined, LegendEntry>();
  let idOnly = 0;
  for (const { entity } of nodes) {
    if (entity?.type !== 'node') {
      idOnly++;
      continue;
    }
    const label = entity.labels[0];
    let entry = entries.get(label);
    if (!entry) {
      entry = { label, slot: labelSlot(label), count: 0 };
      entries.set(label, entry);
    }
    entry.count++;
  }
  return { entries: [...entries.values()], idOnly };
}

/** A placeholder's caption, a node's or an edge's, is its id: the database's text like any other. */
function captioned(graph: Graph): Marked {
  const drawn = drawnGraph(graph, caption);
  const escaped = <T extends { id: string; entity: unknown; caption: string }>(each: T): T =>
    each.entity ? each : { ...each, caption: drawnText(each.id) };
  const marks = new Map(legendOf(drawn).entries.map((entry) => [entry.label, entry]));
  const marked = (node: Drawn['nodes'][number]) => {
    const mark = node.entity?.type === 'node' ? marks.get(node.entity.labels[0]) : undefined;
    const each = escaped(node);
    const name = node.entity?.type === 'node' ? node.entity.props.get('name') : undefined;
    const whole = typeof name === 'string' && name.trim() !== '' ? hovered(name) : each.caption;
    return { ...each, slot: mark?.slot ?? 0, whole };
  };
  return { ...drawn, nodes: drawn.nodes.map(marked), edges: drawn.edges.map(escaped) };
}

export const graphOf = ({ rows }: Table, count: number): Marked =>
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
): Promise<Marked | undefined> {
  let began = now();
  const steps = graphSteps(rows, count, () => now() - began >= SLICE);
  while (!stopped.aborted) {
    const step = steps.next();
    if (step.done) return captioned(step.value);
    await new Promise((turn) => setTimeout(turn, 0));
    began = now();
  }
}

/** A property as it may stand in a node or on a line: none where it is not there or says nothing. */
function property(props: Map<string, Cell> | undefined, key: string): string | undefined {
  const value = props?.get(key);
  if (value === undefined || value === null) return;
  const text = typeof value === 'string' ? value : cellText(value).text;
  return text.trim() === '' ? undefined : text;
}

/** What the choices come to for what is drawn: nothing for what is as standard. */
export function styledBy({ nodes, edges }: Marked, { label, type }: Styles): Styled {
  const node: [string, NonNullable<ReturnType<Styled['nodes']['get']>>][] = [];
  for (const { id, entity } of nodes) {
    const first = entity?.type === 'node' ? entity.labels[0] : undefined;
    const style = first === undefined ? undefined : label.get(first);
    if (!style || entity?.type !== 'node') continue;
    const { colour, step, text } = style;
    let said: string | undefined;
    if (text === 'id') said = id;
    else if (text === 'label') said = first as string;
    else if (text) said = property(entity.props, text.slice(2));
    // Where the property is missing, the id is named as one: a bare number would read as a value.
    const stands = said ?? `id ${id}`;
    node.push([
      id,
      {
        ...(colour && { colour }),
        ...(step && { size: SIZES[step - 1] as number }),
        ...(text && {
          text: drawnText(stands),
          whole: hovered(stands),
          quiet: said === undefined,
        }),
      },
    ]);
  }
  const edge: [string, NonNullable<ReturnType<Styled['edges']['get']>>][] = [];
  for (const { id, entity } of edges) {
    const style = entity?.type === 'edge' ? type.get(entity.relationshipType) : undefined;
    if (!style || entity?.type !== 'edge') continue;
    const { colour, step, text } = style;
    // A line shows its type or a property: what else is stored stands for neither.
    const said = text?.startsWith('p:') ? property(entity.props, text.slice(2)) : undefined;
    edge.push([
      id,
      {
        ...(colour && { colour }),
        ...(step && { width: step }),
        ...(said !== undefined && { text: drawnText(said) }),
      },
    ]);
  }
  return { nodes: new Map(node), edges: new Map(edge) };
}

/** The property names seen on the nodes of this first label, or on the lines of this type. */
function propertiesOf({ nodes, edges }: Marked, kind: Kind, name: string): string[] {
  const seen = new Set<string>();
  for (const { entity } of kind === 'label' ? nodes : edges) {
    const its =
      entity?.type === 'node'
        ? entity.labels[0]
        : entity?.type === 'edge'
          ? entity.relationshipType
          : undefined;
    if (its !== name) continue;
    for (const key of entity?.props.keys() ?? []) {
      if (seen.size >= MOST_PROPERTIES) return [...seen];
      seen.add(key);
    }
  }
  return [...seen];
}

/** By a node's first label, the same colour wherever that label is shown. */
export function colours(token: (name: string) => string): Colours {
  const grey = token('--graph-n0');
  return {
    label: (label) => token(`--graph-n${labelSlot(label)}`),
    placeholder: grey,
    edge: token('--graph-edge'),
  };
}

/** How many nodes of this first label are shown. */
const shownOf = (drawn: Marked, { nodes }: Hidden, label: string | undefined) =>
  drawn.nodes.filter(
    ({ id, entity }) => entity?.type === 'node' && entity.labels[0] === label && !nodes.has(id),
  ).length;

/** A card at least this wide has its panel open, in place of the chips. */
const WIDE = 880;

/** What the panel says of the chosen one. */
function chosenIn({ nodes, edges }: Marked, picked: Picked | undefined): Chosen | undefined {
  if (!picked) return;
  const node = (id: string) => nodes.find((each) => each.id === id) ?? { id, entity: null };
  if (picked.kind === 'node') return { node: node(picked.id) };
  const edge = edges.find((each) => each.id === picked.id);
  if (!edge) return;
  return { edge: { ...edge, source: node(edge.source), target: node(edge.target) } };
}

const counted = (count: number, one: string) =>
  `${count.toLocaleString('en-US')} ${count === 1 ? one : `${one}s`}`;

/** Drawn against all, where anything is left out. */
export function countsNote(drawn: Drawn): string | undefined {
  const { nodes, edges, leftOutNodes, leftOutEdges } = drawn;
  if (leftOutNodes === 0 && leftOutEdges === 0) return;
  const of = (shown: number, out: number, one: string) =>
    `${shown.toLocaleString('en-US')} of ${counted(shown + out, one)}`;
  const lines = edges.length + leftOutEdges;
  const also = lines > 0 ? ` and ${of(edges.length, leftOutEdges, 'relationship')}` : '';
  return `Drawn: ${of(nodes.length, leftOutNodes, 'node')}${also}. The Table view holds all of them.`;
}

/** Why some nodes are bare: only where there are such nodes. */
export function idOnlyNote(count: number): string | undefined {
  if (count === 0) return;
  const [are, them] = count === 1 ? ['node is', 'it'] : ['nodes are', 'them'];
  return `${count.toLocaleString('en-US')} ${are} drawn by id only, because the statement does not return ${them}.`;
}

/** The counts by label and type with what is hidden taken off, as for what is left out. */
function shownCounts(drawn: Marked, gone: ReturnType<typeof goneOf>) {
  const { labels, types, nodes, edges, leftOutNodes, leftOutEdges } = drawn;
  const less = <K,>(tallies: Map<K, { drawn: number; all: number }>, keys: K[]) => {
    const copy = new Map([...tallies].map(([key, tally]) => [key, { ...tally }]));
    for (const key of keys) {
      const tally = copy.get(key);
      if (tally) tally.drawn--;
    }
    return copy;
  };
  return {
    labels: less(
      labels,
      nodes.flatMap(({ id, entity }) =>
        entity?.type === 'node' && gone.nodes.has(id) ? [entity.labels[0]] : [],
      ),
    ),
    types: less(
      types,
      edges.flatMap(({ id, entity }) =>
        entity?.type === 'edge' && gone.edges.has(id) ? [entity.relationshipType] : [],
      ),
    ),
    /** All that is shown, against all of the result. */
    total: {
      nodes: { drawn: nodes.length - gone.nodes.size, all: nodes.length + leftOutNodes },
      edges: { drawn: edges.length - gone.edges.size, all: edges.length + leftOutEdges },
    },
    idOnly: {
      nodes: nodes.filter((node) => !node.entity && !gone.nodes.has(node.id)).length,
      edges: edges.filter((edge) => !edge.entity && !gone.edges.has(edge.id)).length,
    },
  };
}

export const named = ({ nodes, edges }: Drawn) =>
  `Graph of ${counted(nodes.length, 'node')} and ${counted(edges.length, 'relationship')}. The Table view holds the same information.`;

/** Each is looked for or made once for a finished result, and lasts as long as its table. */
const found = new WeakMap<Table, boolean>();
const graphs = new WeakMap<Table, Marked>();
const arrangements = new WeakMap<Table, Arrangement>();
const cameras = new WeakMap<Table, CameraState>();
const chosenOf = new WeakMap<Table, Picked | undefined>();
const hiddenOf = new WeakMap<Table, Hidden>();
/** Where the reader has put nodes: the drawing's own record. */
const placedOf = new WeakMap<Table, Map<string, { x: number; y: number }>>();
/** The room each arrangement was last made for. */
const rooms = new WeakMap<Table, { width: number; height: number }>();
/** Of each drawing that is being prepared or arranged, what stops that. */
const running = new Set<() => void>();
/** Of each drawing that fills the window, what puts it back. */
const filling = new Set<() => void>();

/** Whether the first `count` rows of an ended result have anything to draw. */
export function offersGraph(table: Table, count: number): boolean {
  let has = found.get(table);
  if (has === undefined) {
    has = hasEntity(table.rows, count);
    found.set(table, has);
  }
  return has;
}

/**
 * Stops every preparation, and every layout: its drawing keeps where it had got to. Nothing goes on
 * filling the window.
 */
export function stopLayout(): void {
  for (const leave of filling) leave();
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

interface Props {
  id: number;
  table: Table;
  count: number;
  /** The result's statement and end, for the line at the top of the full window. */
  head?: ReactNode;
}

export function GraphView({ id, table, count, head }: Props) {
  const box = useRef<HTMLElement>(null);
  const stage = useRef<HTMLDivElement>(null);
  const seat = useRef<Seat>(undefined);
  const [state, setState] = useState<State>('off');
  const [name, setName] = useState<string>();
  const [broken, setBroken] = useState<string>();
  const [arranging, setArranging] = useState(false);
  const [unarranged, setUnarranged] = useState(false);
  /** Kept while the drawing is let go, so that what is said of it stays. */
  const [drawn, setDrawn] = useState(() => graphs.get(table));
  const legend = useMemo(() => drawn && legendOf(drawn), [drawn]);
  /** The drawing there is now, for the buttons and keys. */
  const shown = useRef<View>(undefined);
  const [picked, setPicked] = useState(() => chosenOf.get(table));
  /** Opened or closed by the reader; until then the width of the card says. */
  const [asked, setAsked] = useState<boolean>();
  const [wide, setWide] = useState(false);
  const open = asked ?? wide;
  const pick = (next: Picked | undefined) => {
    chosenOf.set(table, next);
    setPicked(next);
    shown.current?.choose(next);
    if (next) setAsked(true);
  };
  /** Set where opening or closing the panel takes the button that was pressed away. */
  const refocus = useRef(false);
  const opener = useRef<HTMLButtonElement>(null);
  useLayoutEffect(() => {
    if (!refocus.current) return;
    refocus.current = false;
    const to = open ? box.current?.querySelector<HTMLElement>('.graph-panel') : opener.current;
    to?.focus({ preventScroll: true });
  }, [open]);
  const [full, setFull] = useState(false);
  /** Whether "Fit to view" would leave the view as it is. */
  const [fits, setFits] = useState(true);
  const filler = useRef<HTMLButtonElement>(null);
  const fill = () => {
    if (full) return setFull(false);
    // Its room in the feed is kept, so that nothing behind it moves.
    const place = box.current?.parentElement;
    if (place) place.style.minHeight = `${place.offsetHeight}px`;
    setFull(true);
  };
  const fills = full && !broken;
  useLayoutEffect(() => {
    const section = box.current;
    if (!fills || !section) return;
    const restore = alone(section);
    const back = () => setFull(false);
    filling.add(back);
    return () => {
      filling.delete(back);
      restore();
      section.parentElement?.style.removeProperty('min-height');
      const held = () => {
        const at = document.activeElement;
        return at === document.body || section.contains(at);
      };
      if (!held()) return;
      // After React, which puts the focus back where it was before this.
      queueMicrotask(() => held() && filler.current?.focus({ preventScroll: true }));
    };
  }, [fills]);
  /** Whether the reader has put any node somewhere. */
  const [moved, setMoved] = useState(() => !!placedOf.get(table)?.size);
  /** Whether a new run stopped the arranging, which a reset takes up anew. */
  const [interrupted, setInterrupted] = useState(() => !!arrangements.get(table)?.interrupted);
  /** Arranges the nodes of the drawing there is. */
  const arrange = useRef<() => void>(undefined);
  const [hidden, setHidden] = useState(() => hiddenOf.get(table) ?? NOTHING);
  /** What was last done to the drawing, read out. */
  const [told, setTold] = useState('');
  const [menu, setMenu] = useState<{
    target: Picked | undefined;
    at: { x: number; y: number };
    /** The button that asked, which the focus goes back to; the drawing where there is none. */
    from?: HTMLElement;
  }>();
  const gone = useMemo(() => drawn && goneOf(drawn, hidden), [drawn, hidden]);
  const counts = useMemo(() => drawn && gone && shownCounts(drawn, gone), [drawn, gone]);
  const hiddenNow = drawn ? hiddenCount(drawn, hidden) : 0;
  const ask = (target: Picked | undefined, x: number, y: number, from?: HTMLElement) =>
    setMenu({ target, at: { x, y }, ...(from && { from }) });
  const asker = useRef(ask);
  asker.current = ask;
  /** Takes `next` for what is hidden, and says what became of the drawing. */
  const change = (next: Hidden) => {
    if (!drawn) return;
    hiddenOf.set(table, next);
    setHidden(next);
    const out = goneOf(drawn, next);
    shown.current?.hide(out);
    const lost =
      picked && (picked.kind === 'node' ? out.nodes.has(picked.id) : out.edges.has(picked.id));
    if (lost) pick(undefined);
    const many = hiddenCount(drawn, next);
    setTold(many === 0 ? 'All is shown again.' : `${many.toLocaleString('en-US')} hidden.`);
  };
  const changed = moved || hiddenNow > 0 || !fits || !!picked || interrupted;
  const reset = () => {
    change(NOTHING);
    pick(undefined);
    shown.current?.reset();
    if (interrupted) arrange.current?.();
    setTold('The drawing is reset.');
  };
  const copy = (text: string, what: string) => {
    const failed = () => setTold(NOT_COPIED);
    if (!navigator.clipboard) return failed();
    navigator.clipboard.writeText(text).then(() => setTold(`Copied ${what}.`), failed);
  };
  /** The entries of the menu of a node, a relationship or the canvas. */
  const itemsOf = (target: Picked | undefined): Item[] => {
    if (!drawn) return [];
    if (!target) {
      return [
        {
          name: 'Show all again',
          icon: 'eye',
          off: hiddenNow === 0 ? 'Nothing is hidden' : undefined,
          act: () => change(NOTHING),
        },
        {
          name: 'Fit to view',
          icon: 'fit',
          off: fits ? WHOLE : undefined,
          act: () => shown.current?.fit(),
        },
        { name: RESET, icon: 'reset', off: changed ? undefined : UNCHANGED, act: reset },
        { name: full ? LEAVE : FILL, icon: full ? 'unfill' : 'fill', act: fill },
      ];
    }
    const { id } = target;
    const list = target.kind === 'node' ? drawn.nodes : drawn.edges;
    const entity = list.find((each) => each.id === id)?.entity;
    const bare = entity ? undefined : 'The result has only its id';
    const copies: Item[] = [
      { name: 'Copy id', icon: 'copy', act: () => copy(id, 'the id') },
      {
        name: 'Copy properties',
        icon: 'copy',
        off: bare,
        // As the JSON view writes them.
        act: () =>
          entity && copy(cellJson({ type: 'map', entries: entity.props }), 'the properties'),
      },
    ];
    if (target.kind === 'edge') {
      return [{ name: 'Hide', icon: 'hide', act: () => change(hide(hidden, [], [id])) }, ...copies];
    }
    const leaves = hanging(drawn, hidden, id);
    return [
      // `Expand` will stand here, above `Hide`, once the server can be asked for more.
      { name: 'Hide', icon: 'hide', act: () => change(hide(hidden, [id])) },
      {
        name: 'Contract',
        icon: 'contract',
        off: leaves.length === 0 ? 'No neighbour hangs on this node alone' : undefined,
        act: () => change(hide(hidden, leaves)),
      },
      {
        name: 'Show only this and its neighbours',
        icon: 'target',
        act: () => change(only(drawn, hidden, id)),
      },
      { name: 'Center here', icon: 'center', act: () => shown.current?.center(id) },
      ...copies,
    ];
  };
  const marking = useSyncExternalStore(highlighting.subscribe, highlighting.on, highlighting.on);
  const giving = useSyncExternalStore(physics.subscribe, physics.on, physics.on);
  // `name` is there while there is a drawing.
  useEffect(() => {
    if (name) shown.current?.highlight(marking);
  }, [name, marking]);
  useEffect(() => {
    if (name) shown.current?.physics(giving);
  }, [name, giving]);
  const chosen = useStyles();
  const styled = useMemo(() => drawn && styledBy(drawn, chosen), [drawn, chosen]);
  // `name` is there while there is a drawing.
  useEffect(() => {
    if (name && styled) shown.current?.style(styled);
  }, [name, styled]);
  /** The label or type whose panel is open, and the chip it is at. */
  const [styling, setStyling] = useState<{ kind: Kind; name: string; anchor: HTMLElement }>();
  const restyle = (kind: Kind, named: string, anchor: HTMLElement) =>
    setStyling((was) =>
      was?.kind === kind && was.name === named ? undefined : { kind, name: named, anchor },
    );
  const picker = useRef(pick);
  picker.current = pick;
  // Before the drawing is asked for, whose room the panel takes from.
  useLayoutEffect(() => {
    const section = box.current;
    if (!section) return;
    const measure = () => setWide(section.clientWidth >= WIDE);
    measure();
    const sized = new ResizeObserver(measure);
    sized.observe(section);
    return () => sized.disconnect();
  }, []);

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
      let arrangement: Arrangement | undefined;
      const onRun = () => {
        if (!view) return mine.stopped();
        halt?.();
        if (halt && arrangement && !arrangement.settled) {
          arrangement.interrupted = true;
          setInterrupted(true);
        }
        view.still();
        running.delete(onRun);
        setArranging(false);
      };
      const release = () => {
        stopped.abort();
        running.delete(onRun);
        halt?.();
        unsubscribe();
        arrange.current = undefined;
        if (view) {
          // The places of a stopped arrangement, with what the reader has moved, are all there is.
          if (arrangement?.interrupted) {
            const { positions } = arrangement;
            view.drawing.forEachNode((node, { x, y }) => positions.set(node, { x, y }));
          }
          cameras.set(table, view.camera());
          setMenu(undefined);
          view.kill();
          shown.current = undefined;
        }
        setName(undefined);
        setArranging(false);
        setFits(true);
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
        setDrawn(drawn);
        const placed = placedOf.get(table) ?? new Map();
        placedOf.set(table, placed);
        const kept: Arrangement = arrangements.get(table) ?? {
          positions: new Map(),
          iterations: 0,
          settled: false,
        };
        arrangement = kept;
        arrangements.set(table, kept);
        // One node is where it belongs: there is nothing to arrange.
        if (drawn.nodes.length < 2) kept.settled = true;
        const paint = () => {
          const style = getComputedStyle(container);
          const token = (property: string) => style.getPropertyValue(property).trim();
          return {
            colours: colours(token),
            canvas: token('--graph-canvas'),
            text: token('--text'),
            muted: token('--text-2'),
            accent: token('--accent-text'),
            control: token('--control'),
            font: token('--font'),
            ink: (slot: number) => token(`--graph-i${slot}`),
          };
        };
        view = draw(
          container,
          drawn,
          paint,
          kept.positions,
          () => mine.lost(),
          cameras.get(table),
          (next) => picker.current(next),
          (target, x, y) => asker.current(target, x, y),
          setFits,
          placed,
          () => setMoved(placed.size > 0),
        );
        view.style(styledBy(drawn, styles()));
        view.highlight(highlighting.on());
        view.physics(physics.on());
        view.choose(chosenOf.get(table));
        view.hide(goneOf(drawn, hiddenOf.get(table) ?? NOTHING));
        shown.current = view;
        unsubscribe = subscribe(view.repaint);
        setName(named(drawn));
        setUnarranged(false);
        // What the chips, the note's box and the zoom box take of each side, with half a circle.
        const note = countsNote(drawn) || drawn.nodes.some((node) => !node.entity);
        const insets = { top: 68, right: 80, bottom: note ? 80 : 40, left: 40 };
        const settled = view;
        const run = () => {
          const room = roomOf(container.clientWidth, container.clientHeight, insets);
          const fit = () => settled.frame(insets, rooms.get(table) ?? room);
          if (kept.settled) fit();
          else rooms.set(table, room);
          halt = startLayout(
            settled.drawing,
            kept,
            (ok) => {
              running.delete(onRun);
              setArranging(false);
              setUnarranged(!ok);
              if (ok) fit();
              settled.still();
            },
            undefined,
            room,
          );
          if (halt) setArranging(true);
          else {
            running.delete(onRun);
            settled.still();
          }
        };
        arrange.current = () => {
          kept.interrupted = false;
          kept.iterations = 0;
          setInterrupted(false);
          settled.unsettle();
          running.add(onRun);
          run();
        };
        run();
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

  const press = (event: KeyboardEvent) => {
    const target = event.target as HTMLElement;
    const nudge = NUDGES.get(event.key);
    if (event.altKey && !event.ctrlKey && !event.metaKey && nudge) {
      if (target !== stage.current) return;
      // Else the browser goes back or forward, whatever is chosen here.
      event.preventDefault();
      if (picked?.kind !== 'node') return;
      const by = event.shiftKey ? STRIDE : STEP;
      const [right, down, to] = nudge;
      // Not while the nodes are arranged, which refuses a move.
      const did = shown.current?.nudge(picked.id, right * by, down * by);
      return did ? setTold(`Node moved ${to}.`) : undefined;
    }
    // With these held a key is the page's or the browser's.
    if (event.ctrlKey || event.metaKey || event.altKey) return;
    // The view of a whole value closes itself.
    if (event.key === 'Escape' && !target.closest('.details')) {
      if (!picked) return full ? setFull(false) : undefined;
      pick(undefined);
      // What had the focus in the panel is gone with what it was of.
      if (target !== stage.current && target.closest('.graph-panel')) stage.current?.focus();
      return;
    }
    // Elsewhere, as in the panel or on a button, the keys keep their own meaning.
    if (target !== stage.current) return;
    if (event.key === 'ContextMenu' || (event.shiftKey && event.key === 'F10')) {
      // Else the browser asks for its own menu too.
      event.preventDefault();
      const at = shown.current?.anchor(picked);
      return at && ask(picked, at.x, at.y);
    }
    if ((event.key === 'Delete' || event.key === 'Backspace') && picked) {
      event.preventDefault();
      const node = picked.kind === 'node';
      return change(hide(hidden, node ? [picked.id] : [], node ? [] : [picked.id]));
    }
    // Through the nodes in their order, one at each press.
    if (event.key === 'Enter' && drawn) {
      event.preventDefault();
      const nodes = drawn.nodes.filter((node) => !hidden.nodes.has(node.id));
      const at = nodes.findIndex((node) => picked?.kind === 'node' && node.id === picked.id);
      const step = event.shiftKey ? Math.max(at, 0) - 1 : at + 1;
      const node = nodes[(step + nodes.length) % nodes.length];
      if (!node) return;
      pick({ kind: 'node', id: node.id });
      return shown.current?.reveal();
    }
    const act = KEYS.get(event.key);
    if (!act || !shown.current) return;
    event.preventDefault();
    act(shown.current);
  };
  const note = drawn && countsNote(drawn);
  // Not where the hint already says that there are no nodes.
  const byId = drawn && !drawn.pathsOnly ? idOnlyNote(counts?.idOnly.nodes ?? 0) : undefined;
  const allHidden = !!drawn && drawn.nodes.length > 0 && hidden.nodes.size >= drawn.nodes.length;
  /** The legend's counts are of what is shown, against all where some is hidden. */
  const keyed = drawn &&
    legend &&
    counts && {
      entries: legend.entries.map((entry) => ({
        ...entry,
        all: entry.count,
        count: shownOf(drawn, hidden, entry.label),
      })),
      idOnly: counts.idOnly.nodes,
    };
  const chip = hiddenNow > 0 && (
    <div className="graph-hidden">
      {hiddenNow.toLocaleString('en-US')} hidden ·
      <button
        type="button"
        className="graph-show"
        aria-label={`Show all: result ${id}`}
        onClick={() => {
          change(NOTHING);
          stage.current?.focus({ preventScroll: true });
        }}
      >
        Show all
      </button>
    </div>
  );
  const says = !name
    ? 'Preparing the drawing.'
    : arranging
      ? 'Arranging the graph'
      : unarranged && UNARRANGED;
  const resting = state === 'waiting' ? WAITING : state === 'stopped' ? STOPPED : LOST;
  const said = broken ?? (state === 'live' ? says || '' : state === 'off' ? '' : resting);
  return (
    <section
      ref={box}
      tabIndex={-1}
      className={fills ? 'graph graph-full' : 'graph'}
      role={fills ? 'dialog' : undefined}
      aria-label={`Graph of result ${id}`}
      onKeyDown={press}
    >
      {fills && (
        // The card's own rules for a statement hold here too.
        <div className="head graph-top">
          {head}
          {note && <span>{note}</span>}
          {chip}
        </div>
      )}
      {/* There before what it says, so that a change is read out; politely. */}
      <p
        role="status"
        className={
          broken ? 'graph-broken' : state === 'live' && says ? 'graph-says' : 'graph-unseen'
        }
      >
        {said}
      </p>
      {/* A second voice, for what was done to the drawing. */}
      <p role="status" className={told === NOT_COPIED ? 'graph-copy' : 'graph-unseen'}>
        {told}
      </p>
      {styling && drawn && (
        <StylePanel
          key={`${styling.kind} ${styling.name}`}
          kind={styling.kind}
          name={styling.name}
          properties={propertiesOf(drawn, styling.kind, styling.name)}
          anchor={styling.anchor}
          onClose={(back) => {
            setStyling(undefined);
            if (back) styling.anchor.focus({ preventScroll: true });
          }}
        />
      )}
      {menu && (
        <GraphMenu
          label={menu.target?.kind === 'node' ? 'Node' : menu.target ? 'Relationship' : 'Drawing'}
          at={menu.at}
          items={itemsOf(menu.target)}
          onClose={(held) => {
            setMenu(undefined);
            if (!held) return;
            const back = menu.from?.isConnected ? menu.from : stage.current;
            back?.focus({ preventScroll: true });
            // What was chosen from the menu may take that button away.
            requestAnimationFrame(() => {
              if (menu.from && !menu.from.isConnected && document.activeElement === document.body) {
                stage.current?.focus({ preventScroll: true });
              }
            });
          }}
        />
      )}
      {!broken && (
        <>
          {drawn?.pathsOnly && <p className="graph-hint">{PATHS_ONLY}</p>}
          <div className="graph-body">
            <div className="graph-frame">
              <div
                ref={stage}
                className="graph-stage"
                {...(name && {
                  role: 'img',
                  'aria-label': name,
                  'aria-keyshortcuts': [
                    'Enter',
                    'Escape',
                    ...KEYS.keys(),
                    ...[...NUDGES.keys()].map((key) => `Alt+${key}`),
                  ].join(' '),
                  tabIndex: 0,
                })}
              />
              {keyed && !(wide && open) && <GraphLegend id={id} {...keyed} onStyle={restyle} />}
              {allHidden && state === 'live' && (
                <div className="graph-rest">
                  <p>Everything is hidden.</p>
                  <button
                    type="button"
                    onClick={() => {
                      change(NOTHING);
                      stage.current?.focus({ preventScroll: true });
                    }}
                  >
                    Show all
                  </button>
                </div>
              )}
              {state !== 'live' && state !== 'off' && (
                <Rest id={id} state={state} box={box} onDraw={() => seat.current?.press()} />
              )}
              {((!full && (note || hiddenNow > 0)) || byId) && (
                <div className="graph-foot">
                  {((!full && note) || byId) && (
                    <div className="graph-note">
                      {!full && note && <p>{note}</p>}
                      {byId && <p>{byId}</p>}
                    </div>
                  )}
                  {!full && chip}
                </div>
              )}
              {/* There while the drawing is not, so that nothing comes and goes. */}
              <div className="graph-zoom">
                {CONTROLS.map(({ name: does, keys, icon, act }) => {
                  const whole = icon === 'fit' && !!name && fits;
                  return (
                    <button
                      key={does}
                      type="button"
                      aria-label={`${does}: result ${id}`}
                      title={whole ? WHOLE : `${does} (${keys[0]} on the drawing)`}
                      aria-disabled={!name || whole}
                      onClick={() => shown.current && act(shown.current)}
                    >
                      <Icon name={icon} />
                    </button>
                  );
                })}
                <button
                  type="button"
                  aria-label={`${RESET}: result ${id}`}
                  title={name && !changed ? UNCHANGED : RESET}
                  aria-disabled={!name || !changed}
                  onClick={() => name && changed && reset()}
                >
                  <Icon name="reset" />
                </button>
                <button
                  type="button"
                  aria-label={`${HIGHLIGHT}: result ${id}`}
                  aria-pressed={marking}
                  title={`${HIGHLIGHT} (${marking ? 'on' : 'off'})`}
                  aria-disabled={!name}
                  onClick={() => name && highlighting.set(!marking)}
                >
                  <Icon name="links" />
                </button>
                <button
                  type="button"
                  aria-label={`${PHYSICS}: result ${id}`}
                  aria-pressed={giving}
                  title={`${PHYSICS} (${giving ? 'on' : 'off'})`}
                  aria-disabled={!name}
                  onClick={() => name && physics.set(!giving)}
                >
                  <Icon name="spring" />
                </button>
                <button
                  ref={filler}
                  type="button"
                  aria-label={`${full ? LEAVE : FILL}: result ${id}`}
                  title={full ? `${LEAVE} (Escape)` : FILL}
                  onClick={fill}
                >
                  <Icon name={full ? 'unfill' : 'fill'} />
                </button>
              </div>
              {!open && (
                <button
                  ref={opener}
                  type="button"
                  className="graph-open"
                  aria-label={`Show details: result ${id}`}
                  onClick={() => {
                    refocus.current = true;
                    setAsked(true);
                  }}
                >
                  Details
                </button>
              )}
            </div>
            {open && drawn && counts && (
              <GraphDetails
                id={id}
                chosen={chosenIn(drawn, picked)}
                styled={styled}
                labels={counts.labels}
                types={counts.types}
                idOnly={counts.idOnly}
                total={counts.total}
                onStyle={restyle}
                onMore={(button) => {
                  const box = button.getBoundingClientRect();
                  ask(picked, box.left, box.bottom + 2, button);
                }}
                onClose={() => {
                  pick(undefined);
                  refocus.current = true;
                  setAsked(false);
                }}
              />
            )}
            {open && !drawn && <div className="graph-panel" />}
          </div>
        </>
      )}
    </section>
  );
}
