/** The drawing itself, on a WebGL context. Reached only through `import()`, as it brings Sigma. */
/// <reference path="./events.d.ts" />
import type { MultiDirectedGraph } from 'graphology';
import Sigma from 'sigma';
import { layerFill, layerPlain, pathCurved, pathLine, pathLoop } from 'sigma/rendering';
import type { CameraState } from 'sigma/types';
import { type Colours, type Drawing, mapGraph, type Position } from './graph.ts';
import type { Drawn } from './limits.ts';
import { type Insets, type Room, roomOf, SPREAD_MOST, spread, written } from './spread.ts';
import { wheelGuard } from './wheel.ts';

export type { CameraState };

/** The page's colours, read anew at each draw, and its font. */
export type Paint = {
  colours: Colours;
  canvas: string;
  text: string;
  muted: string;
  control: string;
  font: string;
  /** Of the lines of what is chosen or under the pointer. */
  accent: string;
  /** The colour of the letters on the fill of this slot. */
  ink: (slot: number) => string;
};

/** The letters inside a node, and the slot of its colour. */
export type Marked = Omit<Drawn, 'nodes'> & {
  nodes: (Drawn['nodes'][number] & { sign: string; slot: number })[];
};

/** One node or relationship of the drawing. */
export type Picked = { kind: 'node' | 'edge'; id: string };

/** What is not drawn: nodes and lines, by id. */
export type Gone = { nodes: ReadonlySet<string>; edges: ReadonlySet<string> };

/** A menu is asked for: of what is there, at this place in the window. */
export type Asked = (target: Picked | undefined, x: number, y: number) => void;

export type View = {
  /** Takes these out of the drawing and puts all others back. Nothing is moved. */
  hide: (gone: Gone) => void;
  /** Brings this node to the middle, at the zoom there is. */
  center: (id: string) => void;
  /** Where this is in the window; the middle of the drawing for none. */
  anchor: (target: Picked | undefined) => { x: number; y: number };
  /** Brings the chosen node into sight, at the zoom there is. */
  reveal: () => void;
  /** Rings it, or marks its line, and dims what it has nothing to do with. */
  choose: (picked: Picked | undefined) => void;
  /** What the layout moves. */
  drawing: Drawing;
  /** Takes the colours again; positions and the view stay. */
  repaint: () => void;
  /** Multiplies the camera's ratio: below one is closer. */
  zoom: (by: number) => void;
  /** The whole drawing again. */
  fit: () => void;
  /** Makes the first fit of a settled drawing lie inside these insets of its box, in pixels. */
  frame: (insets: Insets, made: Room) => void;
  /** Moves the view by these shares of the drawing's width and height. */
  pan: (right: number, down: number) => void;
  /** Where the reader has zoomed and panned to, to be given to a later drawing. */
  camera: () => CameraState;
  /** Gives back the context and everything that was put into the container. */
  kill: () => void;
};

/** A box whose width or height has changed by this share is spread for again. */
const CHANGED = 0.1;
/** How long nodes take to their new places, in milliseconds. */
const GLIDE = 300;
/** How long a box keeps its size before the nodes are spread for it. */
const RESTED = 200;
/** How long a finger rests to ask for the menu, and how far it may stray meanwhile. */
const LONG = 500;
const SLACK = 8;
/** How far outside the box a line's ends may be and its type still be placed. */
const BEYOND = 100;

/** In pixels at the first fit: the radius of a node. */
const RADIUS = 19;
/** With more nodes than this they are drawn small, as they are not spread apart. */
const SMALL_FROM = 151;
const SMALL = 8;
const SMALLEST = 3;
const EDGE_WIDTH = 1.75;
/** A head of two strokes, in widths of the line. */
const HEAD = { length: 18 / EDGE_WIDTH, width: 20 / EDGE_WIDTH };
/** Smaller than this on screen, a node has no letters and no name, and no line a type. */
const LEGIBLE = 9;
const chevron = {
  name: 'chevron',
  length: HEAD.length,
  widthFactor: HEAD.width,
  uniforms: [],
  attributes: [],
  glsl: `float extremity_chevron(vec2 uv, float lengthRatio, float widthRatio) {
  vec2 p = vec2(uv.x, abs(uv.y));
  vec2 a = vec2(0.0, 0.5 * widthRatio - 0.5);
  vec2 ab = vec2(lengthRatio - 0.5, 0.0) - a;
  float arm = length(p - a - ab * clamp(dot(p - a, ab) / dot(ab, ab), 0.0, 1.0));
  float shaft = length(p - vec2(clamp(p.x, 0.0, lengthRatio - 0.5), 0.0));
  return min(arm, shaft) - 0.5;
}`,
};

type Box = [left: number, top: number, right: number, bottom: number];

/** What stands out: the chosen one and its neighbours, and the node under the pointer. */
type Stress = { chosen?: Picked | undefined; hovered?: string | undefined };

/** Whether a node or a relationship belongs to the chosen one. */
function related(drawn: Drawn, chosen: Picked) {
  const nodes = new Set<string>(chosen.kind === 'node' ? [chosen.id] : []);
  const edges = new Set<string>();
  for (const { id, source, target } of drawn.edges) {
    const touches =
      chosen.kind === 'edge' ? id === chosen.id : source === chosen.id || target === chosen.id;
    if (!touches) continue;
    edges.add(id);
    nodes.add(source);
    nodes.add(target);
  }
  return { nodes, edges };
}

/** A share of the way from one colour of the sheet to another. */
function mix(from: string, to: string, share: number): string {
  const part = (colour: string, at: number) => Number.parseInt(colour.slice(at, at + 2), 16);
  return `#${[1, 3, 5]
    .map((at) => Math.round(part(from, at) * (1 - share) + part(to, at) * share))
    .map((value) => value.toString(16).padStart(2, '0'))
    .join('')}`;
}

/** How far what is not the chosen one's is taken towards the canvas. */
const DIM = 0.45;

/** What has been written on: asked by the squares of the drawing that a box touches. */
function taken() {
  const squares = new Map<string, Box[]>();
  const of = ([left, top, right, bottom]: Box) => {
    const keys: string[] = [];
    for (let x = Math.floor(left / 100); x <= Math.floor(right / 100); x++) {
      for (let y = Math.floor(top / 100); y <= Math.floor(bottom / 100); y++)
        keys.push(`${x},${y}`);
    }
    return keys;
  };
  return {
    add(box: Box) {
      for (const key of of(box)) squares.set(key, [...(squares.get(key) ?? []), box]);
    },
    has: (box: Box) =>
      of(box).some((key) =>
        squares
          .get(key)
          ?.some((it) => box[0] < it[2] && it[0] < box[2] && box[1] < it[3] && it[1] < box[3]),
      ),
  };
}

/** What a drawing's lines and texts come to, which no frame changes. */
function measured(context: CanvasRenderingContext2D, drawn: Marked) {
  const between = ({ source, target }: { source: string; target: string }) =>
    source < target ? `${source} ${target}` : `${target} ${source}`;
  const pairs = new Map<string, number>();
  for (const edge of drawn.edges) pairs.set(between(edge), (pairs.get(between(edge)) ?? 0) + 1);
  const widths = new Map<string, number>();
  return {
    /** Whether another line runs between the same two nodes. */
    paired: (edge: { source: string; target: string }) => (pairs.get(between(edge)) ?? 0) > 1,
    /** Of a text in the context's font, measured once. */
    width(text: string): number {
      const key = `${context.font} ${text}`;
      let width = widths.get(key);
      if (width === undefined) {
        width = context.measureText(text).width;
        widths.set(key, width);
      }
      return width;
    },
  };
}

/**
 * Writes on a canvas over the drawing what the library's labels cannot be: letters in the circles,
 * names under them, and types on the lines, each only where it is clear.
 */
function write(
  sheet: HTMLCanvasElement,
  renderer: Sigma,
  drawn: Marked,
  paint: Paint,
  { chosen, hovered }: Stress,
  held: ReturnType<typeof measured>,
): void {
  const context = sheet.getContext('2d');
  if (!context) return;
  const { width, height } = renderer.getDimensions();
  const dots = window.devicePixelRatio;
  sheet.width = width * dots;
  sheet.height = height * dots;
  context.setTransform(dots, 0, 0, dots, 0, 0);
  context.textAlign = 'center';
  context.textBaseline = 'middle';
  context.lineJoin = 'round';
  const radius = renderer.scaleSize(
    (renderer.getNodeDisplayData(drawn.nodes[0]?.id ?? '')?.size as number) ?? RADIUS,
  );
  const framed = (id: string) => renderer.getNodeDisplayData(id) as { x: number; y: number };
  const at = (id: string) => renderer.framedGraphToViewport(framed(id));
  const circles = taken();
  const words = taken();
  const near = chosen && related(drawn, chosen);
  const faded = (stays: boolean) => (stays ? 1 : 1 - DIM);
  /** With the canvas behind each letter, so that no line runs through it. */
  const over = (text: string, x: number, y: number, colour: string) => {
    context.lineWidth = 4;
    context.strokeStyle = paint.canvas;
    context.strokeText(text, x, y);
    context.fillStyle = colour;
    context.fillText(text, x, y);
  };
  const seen = drawn.nodes
    .filter((node) => renderer.getNodeDisplayData(node.id)?.visibility !== 'hidden')
    .map((node) => ({ node, ...at(node.id) }))
    .filter(({ x, y }) => x > -200 && y > -100 && x < width + 200 && y < height + 100);

  for (const { node, x, y } of seen) {
    circles.add([x - radius, y - radius, x + radius, y + radius]);
    context.globalAlpha = faded(!near || near.nodes.has(node.id));
    const picked = chosen?.kind === 'node' && chosen.id === node.id;
    if (picked || hovered === node.id) {
      context.beginPath();
      context.arc(x, y, radius + 4, 0, 2 * Math.PI);
      context.lineWidth = 2.5;
      context.strokeStyle = picked ? paint.text : paint.control;
      context.stroke();
    }
    context.beginPath();
    context.arc(x, y, Math.max(0, radius - 1), 0, 2 * Math.PI);
    context.setLineDash(node.entity ? [] : [3, 3]);
    context.lineWidth = 2;
    context.strokeStyle = node.entity ? paint.canvas : paint.control;
    // On a small node the ring would leave nothing of it to see.
    if (radius >= LEGIBLE) context.stroke();
    context.setLineDash([]);
    if (radius < LEGIBLE) continue;
    context.font = `700 11px ${paint.font}`;
    context.fillStyle = node.entity ? paint.ink(node.slot) : paint.muted;
    context.fillText(node.entity ? node.sign : 'id', x, y);
  }
  if (radius < LEGIBLE) return;

  context.font = `600 12px ${paint.font}`;
  for (const { node, x, y } of seen) {
    const half = held.width(node.caption) / 2;
    const top = y + radius + 4;
    const box: Box = [x - half, top, x + half, top + 14];
    if (words.has(box) || circles.has(box)) continue;
    words.add(box);
    context.globalAlpha = faded(!near || near.nodes.has(node.id));
    over(node.caption, x, top + 7, paint.text);
  }

  context.font = `500 10.5px ${paint.font}`;
  const outside = (a: { x: number; y: number }, b: { x: number; y: number }) =>
    Math.max(a.x, b.x) < -BEYOND ||
    Math.min(a.x, b.x) > width + BEYOND ||
    Math.max(a.y, b.y) < -BEYOND ||
    Math.min(a.y, b.y) > height + BEYOND;
  for (const edge of drawn.edges) {
    const data = renderer.getEdgeDisplayData(edge.id) as unknown as Record<string, number>;
    if ((data as { visibility?: unknown }).visibility === 'hidden') continue;
    // Out of sight, a line's type is not placed.
    const [a, b] = [at(edge.source), at(edge.target)];
    if (outside(a, b)) continue;
    const text = held.width(edge.caption);
    let middle: { x: number; y: number };
    let angle = 0;
    let along = { x: 0, y: 0 };
    let slack = 0;
    if (edge.source === edge.target) {
      // Beyond the loop, which leaves its node up and to the right.
      middle = { x: a.x + 1.4 * radius + text / 2, y: a.y - 1.6 * radius };
    } else {
      const from = framed(edge.source);
      const to = framed(edge.target);
      // The top of a curve is half as far out as its control point.
      const bend = held.paired(edge) ? (data.curvature ?? 0) / 2 : 0;
      middle = renderer.framedGraphToViewport({
        x: (from.x + to.x) / 2 - (to.y - from.y) * bend,
        y: (from.y + to.y) / 2 + (to.x - from.x) * bend,
      });
      // The whole name between the two circles, or none of it.
      const length = Math.hypot(b.x - a.x, b.y - a.y);
      if (text > length - 2 * radius - 4) continue;
      angle = Math.atan((b.y - a.y) / (b.x - a.x || 1e-9));
      // Along the line, towards one end or the other, where the middle is not clear.
      along = { x: (b.x - a.x) / length, y: (b.y - a.y) / length };
      slack = Math.min((length - 2 * radius - 4 - text) / 2, length * 0.3);
    }
    const [cos, sin] = [Math.cos(angle), Math.sin(angle)];
    // Small boxes along the name, so that a slanted one claims no more than it covers.
    const covered = (x: number, y: number): Box[] => {
      const count = Math.ceil(text / 8);
      return Array.from({ length: count + 1 }, (_, step) => {
        const off = (step / count - 0.5) * (text - 6);
        return [x + off * cos - 3, y + off * sin - 4, x + off * cos + 3, y + off * sin + 4] as Box;
      });
    };
    const place = [0, 0.5, -0.5, 1, -1]
      .map((share) => {
        const x = middle.x + along.x * slack * share;
        const y = middle.y + along.y * slack * share;
        return { x, y, boxes: covered(x, y) };
      })
      .find(({ boxes }) => !boxes.some((box) => circles.has(box) || words.has(box)));
    if (!place) continue;
    for (const box of place.boxes) words.add(box);
    context.save();
    context.translate(place.x, place.y);
    context.rotate(angle);
    context.globalAlpha = faded(!near || near.edges.has(edge.id));
    over(edge.caption, 0, 0, paint.muted);
    context.restore();
  }
  // The name under the pointer over all others, also one that had no room.
  const lifted = seen.find(({ node }) => node.id === hovered);
  if (lifted) {
    context.globalAlpha = 1;
    context.font = `700 12px ${paint.font}`;
    over(lifted.node.caption, lifted.x, lifted.y + radius + 11, paint.text);
  }
}

/** One for the page: a drawing may be made in the middle of a scroll. */
const wheel = wheelGuard();
// Heard after the drawings, which keep the page still for the wheels that they take.
addEventListener(
  'wheel',
  (event) => {
    if (!event.defaultPrevented) wheel.scrolled(event);
  },
  { passive: true },
);

/** The nearest box around the drawing that scrolls, else the page. */
function scroller(element: Element): Element | null {
  for (let each = element.parentElement; each; each = each.parentElement) {
    const scrolls = /auto|scroll/.test(getComputedStyle(each).overflowY);
    if (scrolls && each.scrollHeight > each.clientHeight) return each;
    // What fills the window leaves the page behind it where it is.
    if (getComputedStyle(each).position === 'fixed') return null;
  }
  return document.scrollingElement;
}

/** The shapes read more than the mapping writes. */
type Shapes = MultiDirectedGraph<Record<string, unknown>, Record<string, unknown>>;

/** How these lines look for what stands out now. `inks` has the colours of the theme. */
function paintLines(
  drawing: Drawing,
  inks: Drawing,
  ids: string[],
  { canvas, accent }: Paint,
  { chosen, hovered }: Stress,
  near: ReturnType<typeof related> | undefined,
): void {
  const shapes = drawing as unknown as Shapes;
  for (const id of ids) {
    const plain = inks.getEdgeAttribute(id, 'color');
    const lit =
      near?.edges.has(id) ||
      (hovered !== undefined && (shapes.source(id) === hovered || shapes.target(id) === hovered));
    const color = lit ? accent : chosen ? mix(plain, canvas, DIM) : plain;
    const head = shapes.getEdgeAttribute(id, 'arrow') ? 'chevron' : 'none';
    shapes.mergeEdgeAttributes(id, { color, head, width: lit ? 3 : EDGE_WIDTH });
  }
}

/** Writes what the shapes are filled with: a placeholder is the canvas. */
function paintOn(drawing: Drawing, inks: Drawing, drawn: Drawn, paint: Paint, stress: Stress) {
  const near = stress.chosen && related(drawn, stress.chosen);
  (drawing as unknown as Shapes).updateEachNodeAttributes(
    (id, attributes) => {
      const full = inks.getNodeAttribute(id, 'color');
      const color = near && !near.nodes.has(id) ? mix(full, paint.canvas, DIM) : full;
      return Object.assign(attributes, { color, fill: attributes.ring ? paint.canvas : color });
    },
    { attributes: ['color', 'fill'] },
  );
  paintLines(drawing, inks, drawing.edges(), paint, stress, near);
}

/**
 * Draws into `container`, which must have a size. It throws where no drawing can be made. `lost` is
 * called once if the context is taken away; the drawing is then gone, and nothing redraws it.
 */
export function draw(
  container: HTMLElement,
  drawn: Marked,
  paint: () => Paint,
  kept: ReadonlyMap<string, Position>,
  lost: () => void,
  camera?: CameraState,
  picked?: (next: Picked | undefined) => void,
  asked?: Asked,
  /** Told whenever it changes whether "fit" would leave the view as it is. */
  fitting?: (fits: boolean) => void,
): View {
  let now = paint();
  const stress: Stress = {};
  const drawing = mapGraph(drawn, now.colours, kept);
  const size = drawn.nodes.length < SMALL_FROM ? RADIUS : SMALL;
  drawing.updateEachNodeAttributes((_id, attributes) =>
    Object.assign(attributes, { size, visibility: 'visible' }),
  );
  drawing.updateEachEdgeAttributes((_id, attributes) =>
    Object.assign(attributes, { visibility: 'visible' }),
  );
  /** The colours of the theme, taken once for each. */
  let inks = mapGraph(drawn, now.colours);
  paintOn(drawing, inks, drawn, now, stress);
  const renderer = new Sigma(drawing, container, {
    primitives: {
      nodes: { layers: [layerFill()] },
      edges: {
        paths: [pathLine(), pathCurved(), pathLoop()],
        extremities: [chevron],
        layers: [layerPlain()],
      },
    },
    styles: {
      nodes: {
        x: { attribute: 'x' },
        y: { attribute: 'y' },
        size: { attribute: 'size' },
        color: { attribute: 'fill' },
        visibility: { attribute: 'visibility' },
        backdropVisibility: 'hidden',
      },
      edges: {
        size: { attribute: 'width' },
        color: { attribute: 'color' },
        head: { attribute: 'head' },
        visibility: { attribute: 'visibility' },
        path: 'straight',
        parallelPath: 'curved',
        selfLoopPath: 'loop',
      },
      // The page's style sheet draws what is behind.
      stage: { background: 'transparent' },
    },
    settings: {
      // Never `shared`, which puts a style element into the page. With `page` a plain wheel and a
      // touch scroll the page.
      gestureTarget: 'page',
      itemSizesReference: 'screen',
      // All that is written is written by `write`.
      renderLabels: false,
      // A press on a line chooses its relationship.
      enableEdgeEvents: true,
      minEdgeThickness: EDGE_WIDTH,
      // Until the drawing is settled; then `frame` gives each side its own.
      stagePadding: 60,
      // Zoomed out, circles shrink as the room between them does, so that none comes onto another;
      // zoomed in, they grow gently.
      zoomToSizeRatioFunction: (ratio) => (ratio > 1 ? ratio : Math.sqrt(ratio)),
      minCameraRatio: 0.05,
      maxCameraRatio: 20,
    },
  });

  if (camera) renderer.getCamera().setState(camera);
  const sheet = container.appendChild(document.createElement('canvas'));
  sheet.className = 'graph-marks';
  const held = measured(sheet.getContext('2d') as CanvasRenderingContext2D, drawn);
  /** Where "fit" takes the camera: whole, the drawing is fitted as it was first. */
  const fitted = (): CameraState => {
    const whole = { x: 0.5, y: 0.5, ratio: 1, angle: 0 };
    const shown = drawing.filterNodes(
      (id) => renderer.getNodeDisplayData(id)?.visibility !== 'hidden',
    );
    if (shown.length === 0 || shown.length === drawing.order) return whole;
    const places = shown.map((id) =>
      renderer.framedGraphToViewport(renderer.getNodeDisplayData(id) as Position),
    );
    const xs = places.map((at) => at.x);
    const ys = places.map((at) => at.y);
    const [x0, x1] = [Math.min(...xs), Math.max(...xs)];
    const [y0, y1] = [Math.min(...ys), Math.max(...ys)];
    const { width, height } = renderer.getDimensions();
    const { x, y } = renderer.viewportToFramedGraph({ x: (x0 + x1) / 2, y: (y0 + y1) / 2 });
    // With room around for names and boxes, and not so close that a node fills the box.
    const grow = Math.max((x1 - x0) / (width - 160), (y1 - y0) / (height - 150));
    const ratio = Math.max(0.6, renderer.getCamera().getState().ratio * grow);
    return { x, y, ratio, angle: 0 };
  };
  let fits = true;
  const told = () => {
    const at = renderer.getCamera().getState();
    const to = fitted();
    const now = (['x', 'y', 'ratio', 'angle'] as const).every(
      (key) => Math.abs(at[key] - to[key]) < 1e-4,
    );
    if (now === fits) return;
    fits = now;
    fitting?.(now);
  };
  renderer.on('afterRender', () => {
    write(sheet, renderer as unknown as Sigma, drawn, now, stress, held);
    told();
  });
  renderer.refresh();

  /** Painted again for what stands out now. */
  const restress = () => {
    paintOn(drawing, inks, drawn, now, stress);
    renderer.refresh();
  };
  /** Set by a long press, whose lifting is not also a press. */
  let longPressed = false;
  const press = (target: Picked | undefined) => {
    if (!longPressed) picked?.(target);
  };
  renderer.on('clickNode', ({ node }) => press({ kind: 'node', id: node }));
  renderer.on('clickEdge', ({ edge }) => press({ kind: 'edge', id: edge }));
  renderer.on('clickStage', () => press(undefined));
  const ask = (target: Picked | undefined, event: { original: Event }) => {
    const { clientX, clientY } = event.original as MouseEvent;
    asked?.(target, clientX, clientY);
  };
  renderer.on('rightClickNode', ({ node, event }) => ask({ kind: 'node', id: node }, event));
  renderer.on('rightClickEdge', ({ edge, event }) => ask({ kind: 'edge', id: edge }, event));
  renderer.on('rightClickStage', ({ event }) => ask(undefined, event));
  // The browser's own menu, over the drawing alone.
  const quiet = (event: Event) => event.preventDefault();
  container.addEventListener('contextmenu', quiet);
  const hover = (node: string | undefined) => {
    const before = stress.hovered;
    stress.hovered = node;
    container.classList.toggle('graph-over', node !== undefined);
    // Only the lines of the node that was left and of the one that is come to change.
    const lines = [before, node].flatMap((each) => (each === undefined ? [] : drawing.edges(each)));
    const near = stress.chosen && related(drawn, stress.chosen);
    paintLines(drawing, inks, lines, now, stress, near);
    renderer.scheduleRender();
  };
  // A second click chooses no more, and does not zoom, which a pair of presses would by chance.
  for (const twice of ['doubleClickNode', 'doubleClickEdge', 'doubleClickStage'] as const) {
    renderer.on(twice, (event: { preventSigmaDefault: () => void }) => event.preventSigmaDefault());
  }
  renderer.on('enterNode', ({ node }) => hover(node));
  renderer.on('leaveNode', () => hover(undefined));

  const pan = (right: number, down: number) => {
    const { width, height } = renderer.getDimensions();
    const from = renderer.viewportToFramedGraph({ x: width / 2, y: height / 2 });
    const to = renderer.viewportToFramedGraph({
      x: width * (0.5 + right),
      y: height * (0.5 + down),
    });
    const camera = renderer.getCamera();
    const { x, y } = camera.getState();
    camera.setState({ x: x + to.x - from.x, y: y + to.y - from.y });
  };

  // One finger moves the drawing. The style sheet keeps every touch from the browser, so two
  // fingers are made to scroll what is around it.
  const fingers = new Map<number, { x: number; y: number }>();
  let pressing = 0;
  let from = { x: 0, y: 0 };
  /** What is drawn at a place in the window, for a long press. A loop's line is not found. */
  const under = (x: number, y: number): Picked | undefined => {
    const box = container.getBoundingClientRect();
    const point = { x: x - box.left, y: y - box.top };
    const place = (id: string) => {
      const data = renderer.getNodeDisplayData(id);
      return data && data.visibility !== 'hidden'
        ? renderer.framedGraphToViewport(data)
        : undefined;
    };
    for (const { id } of drawn.nodes) {
      const at = place(id);
      const reach = renderer.scaleSize(renderer.getNodeDisplayData(id)?.size) + 6;
      if (at && Math.hypot(at.x - point.x, at.y - point.y) <= reach) return { kind: 'node', id };
    }
    for (const { id, source, target } of drawn.edges) {
      if (renderer.getEdgeDisplayData(id)?.visibility === 'hidden' || source === target) continue;
      const [a, b] = [place(source), place(target)];
      if (!a || !b) continue;
      const [dx, dy] = [b.x - a.x, b.y - a.y];
      const along = ((point.x - a.x) * dx + (point.y - a.y) * dy) / (dx * dx + dy * dy || 1);
      const share = Math.max(0, Math.min(1, along));
      const off = Math.hypot(a.x + share * dx - point.x, a.y + share * dy - point.y);
      if (off <= 10) return { kind: 'edge', id };
    }
    return undefined;
  };
  const touch = (event: PointerEvent) => {
    if (event.pointerType !== 'touch') return;
    const was = fingers.get(event.pointerId);
    const here = { x: event.clientX, y: event.clientY };
    if (event.type === 'pointerup' || event.type === 'pointercancel') {
      clearTimeout(pressing);
      fingers.delete(event.pointerId);
      return;
    }
    fingers.set(event.pointerId, here);
    if (event.type === 'pointerdown') {
      clearTimeout(pressing);
      longPressed = false;
      from = here;
      if (fingers.size > 1) return;
      pressing = window.setTimeout(() => {
        longPressed = true;
        asked?.(under(here.x, here.y), here.x, here.y);
      }, LONG);
      return;
    }
    // A finger that has moved this far is dragging.
    if (Math.hypot(here.x - from.x, here.y - from.y) > SLACK) clearTimeout(pressing);
    if (event.type !== 'pointermove' || !was || longPressed) return;
    const [right, down] = [was.x - event.clientX, was.y - event.clientY];
    if (fingers.size > 1) scroller(container)?.scrollBy(0, down / fingers.size);
    else pan(right / container.clientWidth, down / container.clientHeight);
  };
  const touches = ['pointerdown', 'pointermove', 'pointerup', 'pointercancel'] as const;
  for (const type of touches) container.addEventListener(type, touch);

  /** A wheel zooms about the pointer and leaves the page, at the zoom's limits too. */
  const zoom = (event: WheelEvent) => {
    const by = wheel.over(event);
    if (by === null) return;
    event.preventDefault();
    const box = container.getBoundingClientRect();
    const camera = renderer.getCamera();
    const at = { x: event.clientX - box.left, y: event.clientY - box.top };
    camera.setState(renderer.getViewportZoomedState(at, camera.getState().ratio * by));
  };
  container.addEventListener('wheel', zoom, { passive: false });

  /** The settled places, as the layout left them for the box it was made for. */
  let settled: Map<string, Position> | undefined;
  let framed: { insets: Insets; made: Room } | undefined;
  let gliding = 0;
  let resting = 0;
  let box: [number, number, number, number] | undefined;

  /** Moves the chosen node into sight, where the reader's own view has it outside. */
  const keepChosen = () => {
    const chosen = stress.chosen?.kind === 'node' && stress.chosen.id;
    const data = chosen && renderer.getNodeDisplayData(chosen);
    if (!data) return;
    const { x, y } = renderer.framedGraphToViewport(data);
    const { width, height } = renderer.getDimensions();
    // Clear of the edges, where the boxes of the drawing lie, by less in a small box.
    const [across, down] = [Math.min(40, width / 8), Math.min(40, height / 8)];
    const inside = x > across && y > down && x < width - across && y < height - down;
    if (!inside) pan(x / width - 0.5, y / height - 0.5);
  };

  /** Puts the places and the box of the graph they are seen in, `share` of the way to them. */
  const step = (
    from: Map<string, Position>,
    to: Map<string, Position>,
    boxes: [number[], number[]],
    share: number,
  ) => {
    const between = (a: number, b: number) => a + (b - a) * share;
    const [x0 = 0, x1 = 0, y0 = 0, y1 = 0] = (boxes[1] as number[]).map((end, at) =>
      between(boxes[0][at] as number, end),
    );
    box = [x0, x1, y0, y1];
    renderer.setCustomBBox({ x: [x0, x1], y: [y0, y1] });
    drawing.updateEachNodeAttributes((id, attributes) => {
      const [a, b] = [from.get(id), to.get(id)];
      if (a && b) Object.assign(attributes, { x: between(a.x, b.x), y: between(a.y, b.y) });
      return attributes;
    });
    renderer.refresh();
  };

  const frame: View['frame'] = (insets, made) => {
    framed = { insets, made };
    const { x, y, ratio } = renderer.getCamera().getState();
    // A reader who has zoomed or moved keeps their view.
    if (Math.abs(x - 0.5) > 1e-6 || Math.abs(y - 0.5) > 1e-6 || Math.abs(ratio - 1) > 1e-6) {
      return keepChosen();
    }
    const { clientWidth: width, clientHeight: height } = container;
    const places = () =>
      new Map(drawing.mapNodes((id, at): [string, Position] => [id, { x: at.x, y: at.y }]));
    settled ??= places();
    const room = roomOf(width, height, insets);
    const changed =
      Math.abs(room.width / made.width - 1) > CHANGED ||
      Math.abs(room.height / made.height - 1) > CHANGED;
    let to = settled;
    if (changed && drawing.order > 1 && drawing.order <= SPREAD_MOST) {
      const ids = drawing.nodes();
      const index = new Map(ids.map((id, at) => [id, at]));
      const ends = drawing.mapEdges((_id, _a, source, target): [number, number] => [
        index.get(source) as number,
        index.get(target) as number,
      ]);
      const moved = spread(
        ids.map((id) => ({ ...(settled?.get(id) as Position) })),
        ends,
        {
          ...room,
          ...written(
            drawing.mapNodes((_id, { label }) => label),
            drawing.mapEdges((_id, { label }) => label),
          ),
        },
      );
      to = new Map(ids.map((id, at) => [id, moved[at] as Position]));
    }
    const xs = [...to.values()].map((at) => at.x);
    const ys = [...to.values()].map((at) => at.y);
    const [x0, x1] = [Math.min(...xs), Math.max(...xs)];
    const [y0, y1] = [Math.min(...ys), Math.max(...ys)];
    // Units of the graph in one pixel: one, unless the drawing is larger than the room.
    const scale = Math.max(1, (x1 - x0) / room.width, (y1 - y0) / room.height);
    const spare = (width - room.width - insets.left - insets.right) / 2;
    const first = (x0 + x1) / 2 - (insets.left + spare + room.width / 2) * scale;
    const upper = (y0 + y1) / 2 + (insets.top + room.height / 2) * scale;
    const next = [first, first + width * scale, upper - height * scale, upper];
    renderer.setSetting('stagePadding', 0);
    drawing.updateEachNodeAttributes((_id, attributes) =>
      // Never so small that a node of a large drawing cannot be seen.
      Object.assign(attributes, { size: Math.max(size / scale, Math.min(size, SMALLEST)) }),
    );
    cancelAnimationFrame(gliding);
    const from = places();
    const before = box;
    if (!before || matchMedia('(prefers-reduced-motion: reduce)').matches) {
      step(from, to, [next, next], 1);
      return keepChosen();
    }
    const began = performance.now();
    const glide = () => {
      const share = Math.min(1, (performance.now() - began) / GLIDE);
      step(from, to, [before, next], share * (2 - share));
      if (share < 1) gliding = requestAnimationFrame(glide);
      else keepChosen();
    };
    glide();
  };

  // The library hears the window alone, and a drawer narrows the container without it. Refitted as
  // at a layout step: by the camera being left alone, so that a reader's own zoom is kept.
  const sized = new ResizeObserver(() => {
    // Not while there is no box, which the library refuses.
    if (container.clientWidth === 0 || container.clientHeight === 0) return;
    renderer.resize();
    renderer.refresh();
    // A settled drawing is fitted to its new box once that has come to rest: spreading is work.
    clearTimeout(resting);
    resting = window.setTimeout(() => framed && frame(framed.insets, framed.made), RESTED);
  });
  sized.observe(container);

  let live = true;
  const kill = () => {
    if (!live) return;
    live = false;
    sized.disconnect();
    cancelAnimationFrame(gliding);
    clearTimeout(resting);
    container.removeEventListener('wheel', zoom);
    for (const type of touches) container.removeEventListener(type, touch);
    container.removeEventListener('contextmenu', quiet);
    clearTimeout(pressing);
    sheet.remove();
    renderer.kill();
  };
  // Killed at once: otherwise the library asks for the context back and redraws by itself.
  renderer.on('webglContextLost', () => {
    kill();
    lost();
  });
  const cameraNow = () => renderer.getCamera();
  return {
    drawing,
    repaint: () => {
      now = paint();
      inks = mapGraph(drawn, now.colours);
      paintOn(drawing, inks, drawn, now, stress);
    },
    zoom: (by) => cameraNow().setState({ ratio: cameraNow().getState().ratio * by }),
    fit: () => cameraNow().setState(fitted()),
    hide: (gone) => {
      drawing.updateEachNodeAttributes((id, attributes) =>
        Object.assign(attributes, { visibility: gone.nodes.has(id) ? 'hidden' : 'visible' }),
      );
      drawing.updateEachEdgeAttributes((id, attributes) =>
        Object.assign(attributes, { visibility: gone.edges.has(id) ? 'hidden' : 'visible' }),
      );
      renderer.refresh();
    },
    center: (id) => {
      const data = renderer.getNodeDisplayData(id);
      if (!data) return;
      const { x, y } = renderer.framedGraphToViewport(data);
      const { width, height } = renderer.getDimensions();
      pan(x / width - 0.5, y / height - 0.5);
    },
    anchor: (target) => {
      const box = container.getBoundingClientRect();
      const ids =
        target?.kind === 'node'
          ? [target.id]
          : target && drawing.hasEdge(target.id)
            ? drawing.extremities(target.id)
            : [];
      const places = ids.flatMap((id) => {
        const data = renderer.getNodeDisplayData(id);
        return data ? [renderer.framedGraphToViewport(data)] : [];
      });
      if (places.length === 0) {
        return { x: box.left + box.width / 2, y: box.top + box.height / 2 };
      }
      const mean = (of: (at: { x: number; y: number }) => number) =>
        places.reduce((sum, at) => sum + of(at), 0) / places.length;
      return { x: box.left + mean((at) => at.x), y: box.top + mean((at) => at.y) };
    },
    pan,
    frame,
    reveal: keepChosen,
    choose: (next) => {
      stress.chosen = next;
      restress();
    },
    camera: () => renderer.getCamera().getState(),
    kill,
  };
}
