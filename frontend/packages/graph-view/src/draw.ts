/** The drawing itself, on a WebGL context. Reached only through `import()`, as it brings Sigma. */
/// <reference path="./events.d.ts" />
import type { MultiDirectedGraph } from 'graphology';
import Sigma from 'sigma';
import { layerFill, layerPlain, pathCurved, pathLine, pathLoop } from 'sigma/rendering';
import type { CameraState } from 'sigma/types';
import { type Colours, type Drawing, mapGraph, type Position } from './graph.ts';
import { inkOn } from './ink.ts';
import { inCircle, LINE_HEIGHT, NAME_SIZE } from './label.ts';
import { type Drawn, shownLine, shownName } from './limits.ts';
import { type Motion, motion as motionOf, unstack } from './physics.ts';
import {
  apart,
  type Insets,
  RADIUS,
  type Room,
  roomOf,
  SPREAD_MOST,
  spread,
  written,
} from './spread.ts';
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
  /** The colour of what is written on the fill of this slot. */
  ink: (slot: number) => string;
};

/** The slot of a node's colour, and its name where the caption is cut. */
export type Marked = Omit<Drawn, 'nodes'> & {
  nodes: (Drawn['nodes'][number] & { slot: number; whole: string })[];
};

/** One node or relationship of the drawing. */
export type Picked = { kind: 'node' | 'edge'; id: string };

/** What is not drawn: nodes and lines, by id. */
export type Gone = { nodes: ReadonlySet<string>; edges: ReadonlySet<string> };

/**
 * What the reader has chosen for nodes and lines, by id; what is absent is as standard. `size` is a
 * share of the standard radius, `width` one of five steps, `quiet` a text that stands for one that
 * is not there.
 */
export type Styled = {
  nodes: ReadonlyMap<
    string,
    { colour?: string; size?: number; text?: string; whole?: string; quiet?: boolean }
  >;
  edges: ReadonlyMap<string, { colour?: string; width?: number; text?: string }>;
};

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
  /** Takes what is chosen; circles that have grown onto others are parted, and no more moves. */
  style: (styled: Styled) => void;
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
  /** The layout has stopped moving nodes: from now on the reader may. */
  still: () => void;
  /** Moves a node by this many pixels of the screen, as a drag would. */
  nudge: (id: string, right: number, down: number) => boolean;
  /** Whether choosing, and the pointer, mark connections and dim the rest. */
  highlight: (on: boolean) => void;
  /** Whether the nodes near a moved one give way to it. */
  physics: (on: boolean) => void;
  /** Gives up what was made for the places there are, before the nodes are arranged anew. */
  unsettle: () => void;
  /** Puts every node back to the layout's place, and the view to its fit. */
  reset: () => void;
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
/** How far from a finger a line is looked for. */
const REACH = [0, 4, 7, 10];
const LONG = 500;
const SLACK = 8;
/** A mouse or pen that has moved this far is dragging; a finger, as far as `SLACK`. */
const DRAG = 4;
/** How long, in milliseconds, a pulled node lags behind the one that is moved. */
const LAG = 90;
/** A layout narrower or lower than this counts as this large, for where a moved node is kept. */
const LEAST = 100;
/** What the drawing says of whether a node is in sight. */
type Shown = { visibility?: string };
/** How far outside the box a line's ends may be and its type still be placed. */
const BEYOND = 100;

/** The radius of a large drawing's nodes before it is arranged. */
const SMALL = 8;
const SMALLEST = 3;
const EDGE_WIDTH = 1;
/** By how much a chosen line, or one of the node under the pointer, is wider. */
const LIT = 0.75;
/** The five thicknesses of a line, and of the head of each, in pixels. */
const WIDTHS = [1, 2, 3, 4.5, 6];
const HEADS = [
  { length: 10, width: 8 },
  { length: 12, width: 10 },
  { length: 14, width: 12 },
  { length: 17, width: 15 },
  { length: 21, width: 18 },
];
/** Smaller than this on screen, the ring of a node and its dashes are not drawn. */
const LEGIBLE = 9;
/** With a smaller radius than this, nothing is written in a node or on a line. */
const READABLE = 18;
/** A large drawing writes its types only from a radius of this, after its names. */
const TYPES_FROM = 22;
/** Below this radius the lines of a large drawing have no heads; below the next they are paler. */
const HEADED = 13;
const FAINT = 18;
/** How far the palest line is taken towards the canvas. */
const PALE = 0.45;
/** What share of its widening a line of a large drawing has while its circles are dots. */
const THIN = 0.4;
const TYPE_SIZE = 10;
/** While nodes move, the types of so many lines at most are placed in a frame. */
const MOVING_TYPES = 300;
/** A move ends after so long without the pointer or a key, at rest or not. */
const LONGEST = 1500;
/** Where nothing is to be seen moving: the work of one event, in milliseconds. */
const EVENT = 8;
/** And of parting a large drawing that has a new box. */
const REBOXED = 40;
/** The camera has come to rest when it has not moved for so long. */
const VIEWED = 150;
/** From a line to the middle of its type. */
const ABOVE = 7;
/** A filled head for each thickness; the library has them in widths of the line. */
/**
 * What a line is widened by on a screen of few dots. A width comes out at half as many pixels, and
 * a line of half a pixel is smoothed over two rows of dots into next to nothing. From two dots to
 * the pixel nothing is added.
 */
const widening = (dots: number) => 2.5 * Math.max(0, 2 - Math.max(1, dots));
/** The heads, each of a size in pixels whatever its line was widened by. */
const trianglesFor = (extra: number) =>
  HEADS.map(({ length, width }, at) => ({
    name: `triangle${at + 1}`,
    length: length / ((WIDTHS[at] as number) + extra),
    widthFactor: width / ((WIDTHS[at] as number) + extra),
    uniforms: [],
    attributes: [],
    glsl: `float extremity_triangle${at + 1}(vec2 uv, float lengthRatio, float widthRatio) {
  vec2 p = vec2(uv.x, abs(uv.y));
  float half_ = 0.5 * widthRatio;
  float slant = (p.y * lengthRatio + (p.x - lengthRatio) * half_) / length(vec2(lengthRatio, half_));
  return max(-p.x, slant);
}`,
  }));

type Box = [left: number, top: number, right: number, bottom: number];

/**
 * What stands out: the chosen one and its neighbours, and the node under the pointer. With `plain`
 * the chosen one alone is marked, and nothing that is joined to it.
 */
type Stress = {
  chosen?: Picked | undefined;
  hovered?: string | undefined;
  plain?: boolean;
  /** Nodes are on the move, a node is dragged, or the camera is moving. */
  moving?: boolean;
  dragged?: boolean;
  viewing?: boolean;
};

/** Whether a node or a relationship belongs to the chosen one. */
function related(drawn: Drawn, { chosen, plain }: Stress) {
  if (!chosen || plain) return;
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
  const wrapped = new Map<string, string[]>();
  return {
    /** A name as it stands in its circle; the context's font is that of the first fit. */
    lines(name: string, radius: number): string[] {
      const key = `${radius} ${name}`;
      let lines = wrapped.get(key);
      if (!lines) {
        lines = inCircle(name, (text) => context.measureText(text).width, radius);
        wrapped.set(key, lines);
      }
      return lines;
    },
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
  stress: Stress,
  held: ReturnType<typeof measured>,
  styled: Styled,
): void {
  const { chosen, hovered } = stress;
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
  const sizeOf = (id: string) => styled.nodes.get(id)?.size ?? 1;
  const radiusOf = (id: string) =>
    renderer.scaleSize((renderer.getNodeDisplayData(id)?.size as number) ?? RADIUS);
  // Of a node of the standard size: what is written goes by it, whatever a node's own size.
  const first = drawn.nodes[0]?.id ?? '';
  const radius = radiusOf(first) / sizeOf(first);
  const framed = (id: string) => renderer.getNodeDisplayData(id) as { x: number; y: number };
  const at = (id: string) => renderer.framedGraphToViewport(framed(id));
  const circles = taken();
  const words = taken();
  const near = related(drawn, stress);
  const faded = (stays: boolean) => (stays ? 1 : 1 - DIM);
  const seen = drawn.nodes
    .filter((node) => renderer.getNodeDisplayData(node.id)?.visibility !== 'hidden')
    .map((node) => ({ node, ...at(node.id) }))
    .filter(({ x, y }) => x > -200 && y > -100 && x < width + 200 && y < height + 100);

  // What is written grows and shrinks with its circle.
  const scale = radius / RADIUS;
  for (const { node, x, y } of seen) {
    const radius = radiusOf(node.id);
    circles.add([x - radius, y - radius, x + radius, y + radius]);
    context.globalAlpha = faded(!near || near.nodes.has(node.id));
    const picked = chosen?.kind === 'node' && chosen.id === node.id;
    if (picked || (hovered === node.id && !stress.plain)) {
      context.beginPath();
      context.arc(x, y, radius + 4, 0, 2 * Math.PI);
      context.lineWidth = 2.5;
      context.strokeStyle = picked ? paint.text : paint.control;
      context.stroke();
    }
    // On a small node a ring would leave nothing of it to see.
    if (!node.entity && radius >= LEGIBLE) {
      context.beginPath();
      context.arc(x, y, radius - 1, 0, 2 * Math.PI);
      context.setLineDash([3, 3]);
      context.lineWidth = 1.5;
      context.strokeStyle = paint.control;
      context.stroke();
      context.setLineDash([]);
    }
  }
  if (radius >= READABLE) {
    context.fillStyle = paint.text;
    for (const { node, x, y } of seen) {
      context.globalAlpha = faded(!near || near.nodes.has(node.id));
      const style = styled.nodes.get(node.id);
      if (style?.quiet) context.globalAlpha *= 0.75;
      const ink = style?.colour ? inkOn(style.colour) : paint.ink(node.slot);
      context.fillStyle = node.entity ? ink : paint.muted;
      context.font = `400 ${NAME_SIZE}px ${paint.font}`;
      const lines = held.lines(style?.text ?? node.caption, RADIUS * sizeOf(node.id));
      context.font = `400 ${NAME_SIZE * scale}px ${paint.font}`;
      for (const [at, line] of lines.entries()) {
        context.fillText(line, x, y + (at - (lines.length - 1) / 2) * LINE_HEIGHT * scale);
      }
    }
  }

  const typed = radius >= (drawn.nodes.length > SPREAD_MOST ? TYPES_FROM : READABLE);
  context.font = `400 ${TYPE_SIZE}px ${paint.font}`;
  const spelled = new Map<string, number>();
  const textOf = (edge: { id: string; caption: string }) => shownLine(edge, styled);
  for (const caption of drawn.edges.map(textOf)) {
    if (typed && !spelled.has(caption)) spelled.set(caption, held.width(caption));
  }
  context.font = `400 ${TYPE_SIZE * scale}px ${paint.font}`;
  const outside = (a: { x: number; y: number }, b: { x: number; y: number }) =>
    Math.max(a.x, b.x) < -BEYOND ||
    Math.min(a.x, b.x) > width + BEYOND ||
    Math.max(a.y, b.y) < -BEYOND ||
    Math.min(a.y, b.y) > height + BEYOND;
  let tries =
    stress.moving || stress.dragged || stress.viewing ? MOVING_TYPES : Number.POSITIVE_INFINITY;
  for (const edge of typed ? drawn.edges : []) {
    const data = renderer.getEdgeDisplayData(edge.id) as unknown as Record<string, number>;
    if ((data as { visibility?: unknown }).visibility === 'hidden') continue;
    // Out of sight, a line's type is not placed.
    const [a, b] = [at(edge.source), at(edge.target)];
    if (outside(a, b)) continue;
    const said = textOf(edge);
    const text = (spelled.get(said) as number) * scale;
    const [from_, to_] = [radiusOf(edge.source), radiusOf(edge.target)];
    let middle: { x: number; y: number };
    let angle = 0;
    let along = { x: 0, y: 0 };
    let slack = 0;
    /** To which side of the line its type stands: the outer one of a curve. */
    let side = -1;
    if (edge.source === edge.target) {
      // Beyond the loop, which leaves its node up and to the right.
      middle = { x: a.x + 1.4 * from_ + text / 2, y: a.y - 1.6 * from_ };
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
      if (text > length - from_ - to_ - 4) continue;
      angle = Math.atan((b.y - a.y) / (b.x - a.x || 1e-9));
      const lies = (b.y + a.y) / 2;
      if (bend && (middle.y - lies) * Math.cos(angle) > 0.5) side = 1;
      // Along the line, towards one end or the other, where the middle is not clear.
      along = { x: (b.x - a.x) / length, y: (b.y - a.y) / length };
      slack = Math.min((length - from_ - to_ - 4 - text) / 2, length * 0.3);
    }
    if (tries-- <= 0) break;
    const [cos, sin] = [Math.cos(angle), Math.sin(angle)];
    // Small boxes along the name, so that a slanted one claims no more than it covers.
    const covered = (x: number, y: number): Box[] => {
      const count = Math.ceil(text / 8);
      return Array.from({ length: count + 1 }, (_, step) => {
        const off = (step / count - 0.5) * (text - 6);
        const [cx, cy] = [x + off * cos, y + off * sin];
        return [cx - 3, cy - 4, cx + 3, cy + 4] as Box;
      });
    };
    let place: { x: number; y: number; boxes: Box[] } | undefined;
    for (const share of slack ? [0, 0.5, -0.5, 1, -1] : [0]) {
      // A loop's type is beside it already; a line's stands off the line.
      const off = edge.source === edge.target ? 0 : side * ABOVE * scale;
      const x = middle.x + along.x * slack * share - sin * off;
      const y = middle.y + along.y * slack * share + cos * off;
      const boxes = covered(x, y);
      if (boxes.some((box) => circles.has(box) || words.has(box))) continue;
      place = { x, y, boxes };
      break;
    }
    if (!place) continue;
    for (const box of place.boxes) words.add(box);
    context.save();
    context.translate(place.x, place.y);
    context.rotate(angle);
    context.globalAlpha = faded(!near || near.edges.has(edge.id));
    context.fillStyle = paint.muted;
    context.fillText(said, 0, 0);
    context.restore();
  }
  // The whole name of what is under the pointer, over all else.
  const lifted = seen.find(({ node }) => node.id === hovered);
  if (lifted) {
    context.globalAlpha = 1;
    context.font = `400 12px ${paint.font}`;
    const whole = shownName(lifted.node, styled);
    tip(context, whole, lifted.x, lifted.y, radiusOf(lifted.node.id) + 8, width, height, paint);
  }
}

/** A name on a small box of its own above its node, or below where there is no room above. */
function tip(
  context: CanvasRenderingContext2D,
  name: string,
  x: number,
  y: number,
  clear: number,
  across: number,
  down: number,
  paint: Paint,
): void {
  const wrapped = (most: number) => {
    const lines: string[] = [''];
    for (const glyph of name) {
      const line = lines.at(-1) as string;
      if (line && context.measureText(line + glyph).width > most) lines.push(glyph);
      else lines[lines.length - 1] = line + glyph;
    }
    return lines;
  };
  let lines = wrapped(Math.min(260, across - 16));
  // A very long name takes the drawing's whole width, that it may be read in full.
  if (lines.length * 15 + 7 > down - 8) lines = wrapped(across - 16);
  const wide = Math.max(...lines.map((line) => context.measureText(line).width)) + 14;
  const high = lines.length * 15 + 7;
  const left = Math.max(4, Math.min(x - wide / 2, across - wide - 4));
  const above = y - clear - high > 4 ? y - clear - high : y + clear;
  const top = Math.max(4, Math.min(above, down - high - 4));
  context.fillStyle = paint.canvas;
  context.strokeStyle = paint.control;
  context.lineWidth = 1;
  context.beginPath();
  context.roundRect(left, top, wide, high, 5);
  context.fill();
  context.stroke();
  context.fillStyle = paint.text;
  for (const [at, line] of lines.entries()) {
    context.fillText(line, left + wide / 2, top + 11 + at * 15);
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

/**
 * Of a large drawing: what the library divides its sizes by at this zoom, and the radius that a
 * node of the standard size then has on the screen.
 */
type Zoomed = { factor: number; radius: number };

/** How these lines look for what stands out now. `inks` has the colours of the theme. */
function paintLines(
  drawing: Drawing,
  inks: Drawing,
  ids: string[],
  { canvas, accent }: Paint,
  { chosen, hovered, plain: alone }: Stress,
  near: ReturnType<typeof related>,
  styled: Styled,
): void {
  const shapes = drawing as unknown as Shapes;
  // A large drawing's lines keep their width on the screen at every zoom, and are quiet from afar.
  const zoomed = drawing.getAttribute('zoomed') as Zoomed | undefined;
  const pale = zoomed ? PALE * Math.max(0, Math.min(1, (FAINT - zoomed.radius) / 8)) : 0;
  for (const id of ids) {
    const full = inks.getEdgeAttribute(id, 'color');
    const plain = pale ? mix(full, canvas, pale) : full;
    const lit = alone
      ? chosen?.kind === 'edge' && chosen.id === id
      : near?.edges.has(id) ||
        (hovered !== undefined && (shapes.source(id) === hovered || shapes.target(id) === hovered));
    const color = lit ? accent : chosen && !alone ? mix(plain, canvas, DIM) : plain;
    const step = styled.edges.get(id)?.width ?? 1;
    const headed = !zoomed || zoomed.radius >= HEADED;
    const head = headed && shapes.getEdgeAttribute(id, 'arrow') ? `triangle${step}` : 'none';
    // From afar a large drawing's lines are widened only enough to be seen.
    const close = zoomed
      ? Math.max(0, Math.min(1, (zoomed.radius - HEADED) / (FAINT - HEADED)))
      : 1;
    const extra = (drawing.getAttribute('widened') as number) * (THIN + (1 - THIN) * close);
    const px = (WIDTHS[step - 1] ?? EDGE_WIDTH) + extra + (lit ? LIT : 0);
    const width = px * (zoomed?.factor ?? 1);
    shapes.mergeEdgeAttributes(id, { color, head, width });
  }
}

/** Writes what the shapes are filled with: a placeholder is the canvas. */
function paintOn(
  drawing: Drawing,
  inks: Drawing,
  drawn: Drawn,
  paint: Paint,
  stress: Stress,
  styled: Styled,
) {
  const near = related(drawn, stress);
  (drawing as unknown as Shapes).updateEachNodeAttributes(
    (id, attributes) => {
      const full = inks.getNodeAttribute(id, 'color');
      const color = near && !near.nodes.has(id) ? mix(full, paint.canvas, DIM) : full;
      return Object.assign(attributes, { color, fill: attributes.ring ? paint.canvas : color });
    },
    { attributes: ['color', 'fill'] },
  );
  paintLines(drawing, inks, drawing.edges(), paint, stress, near, styled);
}

/** The colours of the theme, with those that were chosen over them. */
function inksOf(drawn: Drawn, paint: Paint, styled: Styled): Drawing {
  const inks = mapGraph(drawn, paint.colours);
  for (const [id, { colour }] of styled.nodes) {
    if (colour && inks.hasNode(id)) inks.setNodeAttribute(id, 'color', colour);
  }
  for (const [id, { colour }] of styled.edges) {
    if (colour && inks.hasEdge(id)) inks.setEdgeAttribute(id, 'color', colour);
  }
  return inks;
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
  /**
   * Where the reader has put nodes, by id, in shares of the layout's width and height about its
   * middle: so a node keeps its place among the others when they are spread anew. Kept up here, and
   * given to a later drawing.
   */
  placed: Map<string, Position> = new Map(),
  /** Told when a node has been moved, or all of them put back. */
  placing?: () => void,
): View {
  let now = paint();
  const stress: Stress = {};
  const drawing = mapGraph(drawn, now.colours, kept);
  /** Too large to be spread: it is laid out by its structure, and seen from as far as it needs. */
  const large = drawn.nodes.length > SPREAD_MOST;
  const size = RADIUS;
  /** Before a large drawing is arranged its nodes are small. */
  const unframed = large ? RADIUS / SMALL : 1;
  let styled: Styled = { nodes: new Map(), edges: new Map() };
  /** By how much the nodes are drawn smaller than at the first fit, to lie in their box. */
  let shrunk = unframed;
  const shareOf = (id: string) => styled.nodes.get(id)?.size ?? 1;
  /** Never so small that a node of a large drawing cannot be seen. */
  /** The least radius of a dot: less where the nodes stand so close that dots would touch. */
  let least = SMALLEST;
  const sizeNow = (id: string) => Math.max(size / shrunk, Math.min(size, least)) * shareOf(id);
  const leastFor = (layout: Map<string, Position>, scale: number) => {
    const sorted = [...layout].sort(([, a], [, b]) => a.x - b.x);
    const shares = sorted.map(([id]) => shareOf(id));
    const reach = 2 * SMALLEST * scale * shares.reduce((most, each) => Math.max(most, each), 1);
    let room = SMALLEST;
    for (const [i, [, a]] of sorted.entries()) {
      for (let j = i + 1; j < sorted.length; j++) {
        const b = (sorted[j] as [string, Position])[1];
        if (b.x - a.x >= reach) break;
        const apart = Math.hypot(b.x - a.x, b.y - a.y);
        room = Math.min(room, apart / (scale * ((shares[i] as number) + (shares[j] as number))));
      }
    }
    return Math.max(0.1, room);
  };
  drawing.updateEachNodeAttributes((id, attributes) =>
    Object.assign(attributes, { size: sizeNow(id), visibility: 'visible' }),
  );
  drawing.updateEachEdgeAttributes((_id, attributes) =>
    Object.assign(attributes, { visibility: 'visible' }),
  );
  // As the screen is when the drawing is made: the heads are made for it once.
  const extra = widening(window.devicePixelRatio);
  drawing.setAttribute('widened', extra);
  /** The zoom at which the circles of a large drawing have their natural size on the screen. */
  const natural = () => Math.max(size / shrunk, least) / size;
  /** A large drawing's circles grow as the distances do up to their size, then gently. */
  const factor = (ratio: number) => {
    if (!large) return ratio > 1 ? ratio : Math.sqrt(ratio);
    return ratio >= natural() ? ratio : Math.sqrt(ratio * natural());
  };
  const zoomedAt = (ratio: number): Zoomed => ({
    factor: factor(ratio),
    radius: Math.max(size / shrunk, least) / factor(ratio),
  });
  if (large) drawing.setAttribute('zoomed', zoomedAt(camera?.ratio ?? 1));
  /** The colours of the theme, taken once for each. */
  let inks = inksOf(drawn, now, styled);
  paintOn(drawing, inks, drawn, now, stress, styled);
  const renderer = new Sigma(drawing, container, {
    primitives: {
      nodes: { layers: [layerFill()] },
      edges: {
        paths: [pathLine(), pathCurved(), pathLoop()],
        extremities: trianglesFor(extra),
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
      minEdgeThickness: EDGE_WIDTH + extra * (large ? THIN : 1),
      // Until the drawing is settled; then `frame` gives each side its own.
      stagePadding: 60,
      // Zoomed out, circles shrink as the room between them does, so that none comes onto another;
      // zoomed in, they grow gently, and those of a large drawing not before their natural size.
      zoomToSizeRatioFunction: factor,
      minCameraRatio: large ? 0.005 : 0.05,
      maxCameraRatio: 20,
    },
  });

  if (camera) renderer.getCamera().setState(camera);
  const sheet = container.appendChild(document.createElement('canvas'));
  sheet.className = 'graph-marks';
  const held = measured(sheet.getContext('2d') as CanvasRenderingContext2D, drawn);
  /** Whether a node that was put somewhere, or has grown, is out of the box in this view. */
  const outside = (view: CameraState) => {
    const { width, height } = renderer.getDimensions();
    const grown = [...styled.nodes].flatMap(([id, { size: share }]) =>
      (share ?? 1) > 1 ? [id] : [],
    );
    return [...placed.keys(), ...grown].some((id) => {
      const data = renderer.getNodeDisplayData(id);
      if (!data || data.visibility === 'hidden') return false;
      const at = renderer.framedGraphToViewport(data, { cameraState: view });
      // A grown circle is out as soon as its edge is.
      const by = shareOf(id) > 1 ? renderer.scaleSize(data.size as number) : 0;
      return at.x < by || at.y < by || at.x > width - by || at.y > height - by;
    });
  };
  /** Where "fit" takes the camera: whole, the drawing is fitted as it was first. */
  const fitted = (): CameraState => {
    const whole = { x: 0.5, y: 0.5, ratio: 1, angle: 0 };
    const shown = drawing.filterNodes(
      (id) => renderer.getNodeDisplayData(id)?.visibility !== 'hidden',
    );
    if (shown.length === 0) return whole;
    if (shown.length === drawing.order && !outside(whole)) return whole;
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
    const across = Math.max(1, width - 160, width / 4);
    const down = Math.max(1, height - 150, height / 4);
    const grow = Math.max((x1 - x0) / across, (y1 - y0) / down);
    const ratio = Math.max(0.6, renderer.getCamera().getState().ratio * grow);
    if (![x, y, ratio].every(Number.isFinite)) return whole;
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
    write(sheet, renderer as unknown as Sigma, drawn, now, stress, held, styled);
    told();
  });
  renderer.refresh();

  /** Painted again for what stands out now. */
  const restress = () => {
    paintOn(drawing, inks, drawn, now, stress, styled);
    renderer.refresh();
  };
  /** The lines of a large drawing are painted for the zoom there is. */
  const rezoom = () => {
    if (!large) return;
    const was = drawing.getAttribute('zoomed') as Zoomed;
    const next = zoomedAt(renderer.getCamera().getState().ratio);
    if (next.factor === was.factor && next.radius === was.radius) return;
    drawing.setAttribute('zoomed', next);
    paintLines(drawing, inks, drawing.edges(), now, stress, related(drawn, stress), styled);
  };
  renderer.getCamera().on('updated', rezoom);
  let viewed = 0;
  renderer.getCamera().on('updated', () => {
    stress.viewing = true;
    clearTimeout(viewed);
    viewed = window.setTimeout(() => {
      stress.viewing = false;
      renderer.scheduleRender();
    }, VIEWED);
  });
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
    paintLines(drawing, inks, lines, now, stress, related(drawn, stress), styled);
    renderer.scheduleRender();
  };
  // A second click chooses no more, and does not zoom, which a pair of presses would by chance.
  for (const twice of ['doubleClickNode', 'doubleClickEdge', 'doubleClickStage'] as const) {
    renderer.on(twice, (event: { preventSigmaDefault: () => void }) => event.preventSigmaDefault());
  }
  renderer.on('enterNode', ({ node }) => hover(node));
  renderer.on('leaveNode', () => {
    // A node that is dragged stays the one under the pointer.
    if (!held_) hover(undefined);
  });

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
  /** What is drawn at a place in the window, for a long press or a drag. */
  const under = (x: number, y: number): Picked | undefined => {
    const box = container.getBoundingClientRect();
    const point = { x: x - box.left, y: y - box.top };
    const place = (id: string) => {
      const data = renderer.getNodeDisplayData(id);
      return data && data.visibility !== 'hidden'
        ? renderer.framedGraphToViewport(data)
        : undefined;
    };
    let nearest: { id: string; far: number } | undefined;
    for (const { id } of drawn.nodes) {
      const at = place(id);
      if (!at) continue;
      const radius = renderer.scaleSize(renderer.getNodeDisplayData(id)?.size);
      const distance = Math.hypot(at.x - point.x, at.y - point.y);
      if (distance > radius + 6) continue;
      const far = distance <= radius ? distance : distance + 1e6;
      if (!nearest || far < nearest.far) nearest = { id, far };
    }
    const near: Picked | undefined = nearest && { kind: 'node', id: nearest.id };
    // Inside a circle, the circle wins.
    if (nearest && nearest.far < 1e6) return near;
    // A line is found as a press finds it, by what was painted: its bend and its loop too. A finger
    // is not exact, so the places around it are asked, the nearest first.
    const { getHitAtPosition } = renderer as unknown as {
      getHitAtPosition: (at: Position) => { kind: string; key: string } | null;
    };
    for (const reach of REACH) {
      // Off the painted line, a circle that was just missed comes first.
      if (reach && near) return near;
      for (let turn = 0; turn < (reach ? 8 : 1); turn++) {
        const hit = getHitAtPosition.call(renderer, {
          x: point.x + reach * Math.cos((turn * Math.PI) / 4),
          y: point.y + reach * Math.sin((turn * Math.PI) / 4),
        });
        if (hit?.kind === 'edge') return { kind: 'edge', id: hit.key };
      }
    }
    return near;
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
      from = here;
      if (fingers.size > 1) return;
      pressing = window.setTimeout(() => {
        drop();
        longPressed = true;
        asked?.(under(here.x, here.y), here.x, here.y);
      }, LONG);
      return;
    }
    // A finger that has moved this far is dragging.
    if (Math.hypot(here.x - from.x, here.y - from.y) > SLACK) clearTimeout(pressing);
    if (event.type !== 'pointermove' || !was || longPressed || held_) return;
    const [right, down] = [was.x - event.clientX, was.y - event.clientY];
    if (fingers.size > 1) scroller(container)?.scrollBy(0, down / fingers.size);
    else pan(right / container.clientWidth, down / container.clientHeight);
  };
  const touches = ['pointerdown', 'pointermove', 'pointerup', 'pointercancel'] as const;
  for (const type of touches) container.addEventListener(type, touch);

  /** The places of the layout for the box there is, without what the reader has moved. */
  let base: Map<string, Position> | undefined;
  const places = () =>
    new Map(drawing.mapNodes((id, at): [string, Position] => [id, { x: at.x, y: at.y }]));
  /** The middle and size of a layout. */
  const extentOf = (layout: Map<string, Position>) => {
    let [left, right, low, high] = [
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
    ];
    for (const { x, y } of layout.values()) {
      [left, right] = [Math.min(left, x), Math.max(right, x)];
      [low, high] = [Math.min(low, y), Math.max(high, y)];
    }
    return {
      x: (left + right) / 2,
      y: (low + high) / 2,
      width: Math.max(right - left, LEAST),
      height: Math.max(high - low, LEAST),
    };
  };
  /** A layout with the nodes that the reader has moved in their own places among it. */
  const withPlaced = (layout: Map<string, Position>) => {
    if (placed.size === 0) return layout;
    const { x, y, width, height } = extentOf(layout);
    const all = new Map(layout);
    for (const [id, share] of placed) {
      if (all.has(id)) all.set(id, { x: x + share.x * width, y: y + share.y * height });
    }
    return all;
  };

  /** The layout with circles that lie on one another parted; `fixed` ids stay. */
  const parted = (layout: Map<string, Position>, fixed: ReadonlyMap<string, unknown>) => {
    const larger = [...styled.nodes.values()].some(({ size: share }) => (share ?? 1) > 1);
    if (!larger) return layout;
    const ids = [...layout.keys()];
    const moved = separated(
      layout,
      ids,
      new Set(ids.flatMap((id, at) => (fixed.has(id) ? [at] : []))),
    );
    return new Map(ids.map((id, at) => [id, moved[at] as Position]));
  };

  /** Any circle that lies on another moves off it, whoever put it there. */
  const unstacked = (layout: Map<string, Position>) => {
    const ids = [...layout.keys()];
    const moved = separated(layout, ids, new Set(), 0);
    return new Map(ids.map((id, at) => [id, moved[at] as Position]));
  };
  /** Every pair is looked at in a drawing that is spread; a larger one is parted by a grid. */
  const separated = (
    layout: Map<string, Position>,
    ids: string[],
    fixed: ReadonlySet<number>,
    off?: number,
  ) => {
    const at = ids.map((id) => layout.get(id) as Position);
    const radii = ids.map((id) => RADIUS * shareOf(id));
    if (ids.length <= SPREAD_MOST) return apart(at, radii, fixed, off);
    const bodies = at.map(({ x, y }, i) => ({ x, y, radius: radii[i] as number }));
    return unstack(bodies, fixed, performance.now() + REBOXED);
  };

  let still = false;
  /** Before a node is first moved: the box of the graph stays, so that nothing else does move. */
  const hold = () => {
    base ??= places();
    if (box) return;
    const { x, y } = renderer.getBBox();
    box = [...x, ...y] as [number, number, number, number];
    renderer.setCustomBBox({ x, y });
  };
  /** Records where these nodes now are. */
  const put = (
    ids: Iterable<string>,
    where = (id: string) => drawing.getNodeAttributes(id) as Position,
  ) => {
    const { x, y, width, height } = extentOf(base as Map<string, Position>);
    for (const id of ids) {
      const at = where(id);
      placed.set(id, { x: (at.x - x) / width, y: (at.y - y) / height });
    }
    placing?.();
  };
  /**
   * Parts the circles in `loose` from those in sight that they lie on. The others stay, and the new
   * places are kept as moved ones.
   */
  const giveRoom = (loose: ReadonlySet<string>) => {
    const layout = places();
    const ids = drawing.filterNodes((_id, at) => (at as Shown).visibility !== 'hidden');
    const stay = new Set(ids.flatMap((id, at) => (loose.has(id) ? [] : [at])));
    const moved = separated(layout, ids, stay, 0);
    const pushed = ids.filter((id, at) => {
      const [was, to] = [layout.get(id) as Position, moved[at] as Position];
      return Math.hypot(to.x - was.x, to.y - was.y) > 0.5;
    });
    if (pushed.length === 0) return;
    hold();
    for (const id of pushed) drawing.mergeNodeAttributes(id, moved[ids.indexOf(id)] as Position);
    put(pushed);
    renderer.refresh();
  };
  const moveTo = (id: string, point: Position) => {
    drawing.mergeNodeAttributes(id, renderer.viewportToGraph(point));
  };

  /** Whether the nodes near a moved one give way, and the move during which they do. */
  let yielding = true;
  let motion:
    | {
        id: string;
        ids: string[];
        step: Motion['step'];
        /** Where each node stood before the move. */
        was: Map<string, Position>;
        /** Let go: the move ends once the others are at rest. */
        loose: boolean;
        frame: number;
        last: number;
        /** When the pointer or a key last moved it. */
        since: number;
      }
    | undefined;
  const reduced = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const beginMotion = (id: string) => {
    if (!yielding) return;
    const shown = (at: object) => (at as Shown).visibility !== 'hidden';
    // A place that is no number would never come to rest.
    const ids = drawing.filterNodes(
      (_id, at) => shown(at) && Number.isFinite(at.x) && Number.isFinite(at.y),
    );
    const index = new Map(ids.map((node, at) => [node, at]));
    const edges = drawing
      .filterEdges((_id, at) => shown(at))
      .map((edge) => [index.get(drawing.source(edge)), index.get(drawing.target(edge))])
      .filter((ends): ends is [number, number] => !ends.includes(undefined));
    const held = index.get(id);
    if (held === undefined) return;
    // Units of the graph in one pixel of the screen.
    const unit =
      Math.abs(
        renderer.viewportToGraph({ x: 100, y: 0 }).x - renderer.viewportToGraph({ x: 0, y: 0 }).x,
      ) / 100;
    const bodies = ids.map((node) => {
      const { x, y } = drawing.getNodeAttributes(node);
      const drawnAt = renderer.scaleSize(renderer.getNodeDisplayData(node)?.size) * unit;
      return { x, y, radius: Math.max(RADIUS * shareOf(node), drawnAt || 0) };
    });
    const { step } = motionOf(bodies, edges, held);
    const was = new Map(ids.map((node, at) => [node, bodies[at] as Position]));
    motion = { id, ids, step, was, loose: false, frame: 0, last: 0, since: 0 };
    stress.moving = true;
  };
  /** One frame of the move; whether all is at rest. */
  const advance = (ease: number, last?: number) => {
    if (!motion) return true;
    const { x, y } = drawing.getNodeAttributes(motion.id);
    const { moved, still } = motion.step({ x, y }, ease, last);
    for (const [at, to] of moved) drawing.mergeNodeAttributes(motion.ids[at] as string, to);
    return still;
  };
  /** Ends a move at once: every node that is elsewhere than it was keeps its new place. */
  const settleMotion = () => {
    if (!motion) return;
    cancelAnimationFrame(motion.frame);
    if (!advance(1)) advance(1, performance.now() + EVENT);
    const { was } = motion;
    motion = undefined;
    stress.moving = false;
    put(
      [...was.keys()].filter((id) => {
        const at = drawing.getNodeAttributes(id);
        const from = was.get(id) as Position;
        return Math.hypot(at.x - from.x, at.y - from.y) > 0.5;
      }),
    );
    renderer.scheduleRender();
  };
  /** Puts all back as it was before the move. */
  const undoMotion = () => {
    if (!motion) return;
    cancelAnimationFrame(motion.frame);
    for (const [id, { x, y }] of motion.was) drawing.mergeNodeAttributes(id, { x, y });
    motion = undefined;
    stress.moving = false;
  };
  /** The others stay where they are from now; what was is still there to go back to. */
  const unfollow = () => {
    if (!motion) return;
    cancelAnimationFrame(motion.frame);
    motion.frame = 0;
    motion.step = () => ({ moved: new Map(), still: true });
  };
  /** Takes up the drag anew among the nodes there are now. */
  const rejoin = () => {
    if (!held_?.dragged) return;
    const was = motion?.was;
    if (motion) cancelAnimationFrame(motion.frame);
    motion = undefined;
    beginMotion(held_.id);
    const next = motion as { was: Map<string, Position> } | undefined;
    if (next && was) next.was = new Map([...next.was, ...was]);
    follow();
  };
  /** Draws frames until the others are at rest, and none after. */
  const follow = () => {
    if (!motion) return;
    motion.since = performance.now();
    if (reduced()) {
      // At once, parted or not after a moment's work.
      while (!advance(1) && performance.now() - motion.since < EVENT);
      if (motion.loose) settleMotion();
      return;
    }
    if (motion.frame) return;
    motion.last = performance.now();
    const tick = (now: number) => {
      if (!motion) return;
      const passed = Math.min(64, Math.max(0, now - motion.last));
      motion.last = now;
      motion.frame = 0;
      const rested = advance(1 - Math.exp(-passed / LAG)) || now - motion.since > LONGEST;
      if (!rested) motion.frame = requestAnimationFrame(tick);
      else if (motion.loose) settleMotion();
    };
    motion.frame = requestAnimationFrame(tick);
  };

  /** The node that a pointer holds. */
  /** What came to move the nodes while one was held: done when it is let go. */
  const deferred: (() => void)[] = [];
  /** Puts a glide at its end at once. */
  let finishGlide: (() => void) | undefined;
  let held_:
    | {
        id: string;
        pointer: number;
        /** Where the pointer came down, and the node from there. */
        start: Position;
        off: Position;
        was: Position;
        dragged: boolean;
      }
    | undefined;
  /** Lets go of the node: it stays where it is, or with `back` returns to where it was. */
  const drop = (back = false) => {
    const drag = held_;
    if (!drag) return;
    held_ = undefined;
    removeEventListener('keydown', onEscape, true);
    container.classList.remove('graph-dragging');
    if (container.hasPointerCapture(drag.pointer)) container.releasePointerCapture(drag.pointer);
    if (!drag.dragged) {
      // A press that was no drag held up a new box all the same.
      for (const waited of deferred.splice(0)) waited();
      return;
    }
    stress.dragged = false;
    if (back) {
      undoMotion();
      drawing.mergeNodeAttributes(drag.id, drag.was);
    } else {
      put([drag.id]);
      if (motion) motion.loose = true;
      follow();
    }
    // Where it was let go may be out of the box, which "fit" is then for.
    renderer.scheduleRender();
    for (const waited of deferred.splice(0)) waited();
  };
  const onEscape = (event: KeyboardEvent) => {
    if (event.key !== 'Escape' || !held_?.dragged) return;
    event.preventDefault();
    event.stopPropagation();
    drop(true);
  };
  const grab = (event: PointerEvent) => {
    finishGlide?.();
    if (!held_) settleMotion();
    // A second finger ends a drag; the two then scroll.
    if (held_) return drop();
    longPressed = false;
    if (!still || !event.isPrimary || event.button !== 0 || event.ctrlKey) return;
    const target = under(event.clientX, event.clientY);
    if (target?.kind !== 'node') return;
    const data = renderer.getNodeDisplayData(target.id) as Position;
    const on = renderer.framedGraphToViewport(data);
    const bounds = container.getBoundingClientRect();
    const start = { x: event.clientX, y: event.clientY };
    const off = { x: on.x - (start.x - bounds.left), y: on.y - (start.y - bounds.top) };
    const { x, y } = drawing.getNodeAttributes(target.id);
    held_ = {
      id: target.id,
      pointer: event.pointerId,
      start,
      off,
      was: { x, y },
      dragged: false,
    };
    container.setPointerCapture(event.pointerId);
    addEventListener('keydown', onEscape, true);
    // The library does not hear of it, so it neither pans nor presses. A finger's long press does.
    if (event.pointerType !== 'touch') event.stopPropagation();
  };
  const drag = (event: PointerEvent) => {
    if (!held_ || event.pointerId !== held_.pointer) return;
    const { id, start, off } = held_;
    const far = Math.hypot(event.clientX - start.x, event.clientY - start.y);
    if (!held_.dragged) {
      if (far < (event.pointerType === 'touch' ? SLACK : DRAG)) return;
      hold();
      held_.dragged = true;
      // Its lifting is not a press.
      longPressed = true;
      clearTimeout(pressing);
      container.classList.add('graph-dragging');
      stress.dragged = true;
      beginMotion(id);
    }
    const bounds = container.getBoundingClientRect();
    moveTo(id, {
      x: event.clientX - bounds.left + off.x,
      y: event.clientY - bounds.top + off.y,
    });
    follow();
  };
  const release = (event: PointerEvent) => {
    if (!held_ || event.pointerId !== held_.pointer) return;
    const { id, dragged } = held_;
    drop(event.type === 'pointercancel');
    // A finger's tap is heard by the library.
    const tap = event.type === 'pointerup' && event.pointerType !== 'touch';
    if (tap && !dragged) press({ kind: 'node', id });
  };
  const lose = (event: PointerEvent) => {
    if (held_?.pointer === event.pointerId) drop();
  };
  container.addEventListener('pointerdown', grab, true);
  container.addEventListener('pointermove', drag);
  container.addEventListener('pointerup', release);
  container.addEventListener('pointercancel', release);
  container.addEventListener('lostpointercapture', lose);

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
    if (!width || !height) return;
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

  /** `resized`: the nodes have another size, so the layout is kept and the view fitted anew. */
  const frame = (insets: Insets, made: Room, resized = false) => {
    if (!held_) settleMotion();
    framed = { insets, made };
    const { x, y, ratio } = renderer.getCamera().getState();
    // A reader who has zoomed or moved keeps their view. A drawing that has no box yet, made again
    // or zoomed while it was arranged, takes over its layout first, under that view.
    const own = Math.abs(x - 0.5) > 1e-6 || Math.abs(y - 0.5) > 1e-6 || Math.abs(ratio - 1) > 1e-6;
    if (!resized && own && box) return keepChosen();
    if (held_) {
      deferred.push(() => frame(insets, made, resized));
      return;
    }
    const { clientWidth: width, clientHeight: height } = container;
    settled ??= places();
    // Circles larger than the standard need as much more room at each edge as they are larger.
    const larger = drawing.nodes().reduce((most, id) => Math.max(most, shareOf(id)), 1);
    const over = (larger - 1) * (large ? SMALL : size);
    const within = roomOf(width, height, insets);
    const room = {
      width: Math.max(1, within.width - 2 * over),
      height: Math.max(1, within.height - 2 * over),
    };
    const changed =
      Math.abs(room.width / made.width - 1) > CHANGED ||
      Math.abs(room.height / made.height - 1) > CHANGED;
    let to = (resized && base) || settled;
    if (!resized && changed && drawing.order > 1 && drawing.order <= SPREAD_MOST) {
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
            drawing.mapEdges((_id, { label }) => label),
            drawing.mapNodes((_id, { radius }) => radius ?? RADIUS),
          ),
        },
      );
      to = new Map(ids.map((id, at) => [id, moved[at] as Position]));
    }
    base = to;
    let goal = parted(withPlaced(to), placed);
    if ((changed || resized) && placed.size > 0) {
      const before = goal;
      goal = unstacked(goal);
      // Kept, so that the drawing made again shows the same.
      const pushed = [...goal].filter(([id, at]) => {
        const was = before.get(id) as Position;
        return Math.hypot(at.x - was.x, at.y - was.y) > 0.5;
      });
      if (pushed.length > 0) {
        put(
          pushed.map(([id]) => id),
          (id) => goal.get(id) as Position,
        );
      }
    }
    // Parted circles and those that were put somewhere are fitted too, where the view is fitted anew.
    const shown = resized ? goal : to;
    const xs = [...shown.values()].map((at) => at.x);
    const ys = [...shown.values()].map((at) => at.y);
    const [x0, x1] = [Math.min(...xs), Math.max(...xs)];
    const [y0, y1] = [Math.min(...ys), Math.max(...ys)];
    // Units of the graph in one pixel: one, unless the drawing is larger than the room.
    const scale = Math.max(1, (x1 - x0) / room.width, (y1 - y0) / room.height);
    const spare = (width - room.width - insets.left - insets.right) / 2;
    const above = insets.top + over;
    const first = (x0 + x1) / 2 - (insets.left + spare + room.width / 2) * scale;
    const upper = (y0 + y1) / 2 + (above + room.height / 2) * scale;
    const next = [first, first + width * scale, upper - height * scale, upper];
    renderer.setSetting('stagePadding', 0);
    shrunk = scale;
    least = leastFor(goal, scale);
    drawing.updateEachNodeAttributes((id, attributes) =>
      Object.assign(attributes, { size: sizeNow(id) }),
    );
    rezoom();
    cancelAnimationFrame(gliding);
    const from = places();
    const before = box;
    const done = () => {
      finishGlide = undefined;
      // A view that was fitted by hand is not the first one, and is fitted again in its turn.
      if (resized && own) renderer.getCamera().animate(fitted(), { duration: GLIDE });
      keepChosen();
    };
    if (!before || matchMedia('(prefers-reduced-motion: reduce)').matches) {
      step(from, goal, [next, next], 1);
      return done();
    }
    const began = performance.now();
    const glide = () => {
      const share = Math.min(1, (performance.now() - began) / GLIDE);
      step(from, goal, [before, next], share * (2 - share));
      if (share < 1) gliding = requestAnimationFrame(glide);
      else done();
    };
    finishGlide = () => {
      cancelAnimationFrame(gliding);
      step(from, goal, [before, next], 1);
      done();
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
    clearTimeout(viewed);
    container.removeEventListener('wheel', zoom);
    deferred.length = 0;
    drop();
    settleMotion();
    container.removeEventListener('pointerdown', grab, true);
    container.removeEventListener('pointermove', drag);
    container.removeEventListener('pointerup', release);
    container.removeEventListener('pointercancel', release);
    container.removeEventListener('lostpointercapture', lose);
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
      inks = inksOf(drawn, now, styled);
      paintOn(drawing, inks, drawn, now, stress, styled);
    },
    style: (next) => {
      if (!held_) settleMotion();
      const sized = drawing.nodes().some((id) => (next.nodes.get(id)?.size ?? 1) !== shareOf(id));
      styled = next;
      if (sized && box) least = leastFor(places(), shrunk);
      for (const edge of drawn.edges) {
        const label = shownLine(edge, next);
        drawing.setEdgeAttribute(edge.id, 'label', label);
      }
      drawing.updateEachNodeAttributes((id, attributes) =>
        Object.assign(attributes, { size: sizeNow(id), radius: RADIUS * shareOf(id) }),
      );
      inks = inksOf(drawn, now, styled);
      // Nothing moves before the layout has stopped, which then knows the sizes. A view that is
      // fitted, or that the reader has not moved, is fitted again; a view of their own stays.
      const { x, y, ratio } = renderer.getCamera().getState();
      const first = Math.hypot(x - 0.5, y - 0.5, ratio - 1) < 1e-6;
      const refit = sized && still && (first || fits) ? framed : undefined;
      const part = () => {
        const at = places();
        const goal = parted(at, placed);
        if (goal !== at) {
          hold();
          for (const [id, to] of goal) {
            if (placed.has(id)) continue;
            const was = at.get(id) as Position;
            if (was.x === to.x && was.y === to.y) continue;
            drawing.mergeNodeAttributes(id, to);
            base?.set(id, to);
            settled?.set(id, to);
          }
          renderer.refresh();
          // Two that were both moved gave way to neither above.
          giveRoom(new Set(placed.keys()));
        }
      };
      paintOn(drawing, inks, drawn, now, stress, styled);
      renderer.refresh();
      if (!sized || !still) return;
      // A held node stays under the pointer: the others give it room once it is let go.
      if (refit) frame(refit.insets, refit.made, true);
      else if (held_) deferred.push(part);
      else part();
    },
    zoom: (by) => cameraNow().setState({ ratio: cameraNow().getState().ratio * by }),
    fit: () => cameraNow().setState(fitted()),
    hide: (gone) => {
      // A held node that is taken away is let go back.
      if (held_ && gone.nodes.has(held_.id)) drop(true);
      else if (!held_) settleMotion();
      const back = new Set(
        drawing.filterNodes(
          (id, at) => (at as Shown).visibility === 'hidden' && !gone.nodes.has(id),
        ),
      );
      drawing.updateEachNodeAttributes((id, attributes) =>
        Object.assign(attributes, { visibility: gone.nodes.has(id) ? 'hidden' : 'visible' }),
      );
      drawing.updateEachEdgeAttributes((id, attributes) =>
        Object.assign(attributes, { visibility: gone.edges.has(id) ? 'hidden' : 'visible' }),
      );
      renderer.refresh();
      if (still && back.size > 0) giveRoom(back);
      if (yielding) rejoin();
    },
    center: (id) => {
      const data = renderer.getNodeDisplayData(id);
      if (!data) return;
      const { x, y } = renderer.framedGraphToViewport(data);
      const { width, height } = renderer.getDimensions();
      if (width && height) pan(x / width - 0.5, y / height - 0.5);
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
    still: () => {
      still = true;
    },
    unsettle: () => {
      deferred.length = 0;
      drop();
      settleMotion();
      cancelAnimationFrame(gliding);
      finishGlide = undefined;
      still = false;
      base = settled = framed = box = undefined;
      shrunk = unframed;
      least = SMALLEST;
      drawing.updateEachNodeAttributes((id, attributes) =>
        Object.assign(attributes, { size: sizeNow(id) }),
      );
      rezoom();
      renderer.setCustomBBox(null);
      renderer.setSetting('stagePadding', 60);
      renderer.refresh();
    },
    nudge: (id, right, down) => {
      // While a pointer holds a node, the move is its own.
      if (!still || held_ || !renderer.getNodeDisplayData(id)) return false;
      // A glide would write its own places over the move.
      finishGlide?.();
      hold();
      // A key that is held goes on with the move it began.
      if (motion?.id !== id) {
        settleMotion();
        beginMotion(id);
      }
      const { x, y } = renderer.framedGraphToViewport(renderer.getNodeDisplayData(id) as Position);
      moveTo(id, { x: x + right, y: y + down });
      put([id]);
      if (motion) motion.loose = true;
      follow();
      renderer.scheduleRender();
      keepChosen();
      return true;
    },
    reset: () => {
      deferred.length = 0;
      drop();
      undoMotion();
      finishGlide = undefined;
      cancelAnimationFrame(gliding);
      placed.clear();
      if (base) {
        const layout = base;
        drawing.updateEachNodeAttributes((id, attributes) =>
          Object.assign(attributes, layout.get(id)),
        );
      }
      cameraNow().setState({ x: 0.5, y: 0.5, ratio: 1, angle: 0 });
      renderer.refresh();
      if (framed) frame(framed.insets, framed.made);
      placing?.();
    },
    reveal: keepChosen,
    choose: (next) => {
      stress.chosen = next;
      restress();
    },
    highlight: (on) => {
      stress.plain = !on;
      restress();
    },
    physics: (on) => {
      if (!on) {
        if (held_) unfollow();
        else settleMotion();
      }
      const again = on && !yielding;
      yielding = on;
      if (again) rejoin();
    },
    camera: () => renderer.getCamera().getState(),
    kill,
  };
}
