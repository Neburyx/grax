/** The drawing itself, on a WebGL context. Reached only through `import()`, as it brings Sigma. */
/// <reference path="./events.d.ts" />
import type { MultiDirectedGraph } from 'graphology';
import Sigma from 'sigma';
import { layerFill, layerPlain, pathCurved, pathLine, pathLoop } from 'sigma/rendering';
import type { CameraState } from 'sigma/types';
import { type Colours, type Drawing, mapGraph, type Position } from './graph.ts';
import type { Drawn } from './limits.ts';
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

export type View = {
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
  frame: (insets: { top: number; right: number; bottom: number; left: number }) => void;
  /** Moves the view by these shares of the drawing's width and height. */
  pan: (right: number, down: number) => void;
  /** Where the reader has zoomed and panned to, to be given to a later drawing. */
  camera: () => CameraState;
  /** Gives back the context and everything that was put into the container. */
  kill: () => void;
};

/** In pixels at the first fit, as the approved drawing has them. */
const RADIUS = 19;
/** With more nodes than this they are drawn small, as they are not spread apart. */
const SMALL_FROM = 151;
const SMALL = 8;
const EDGE_WIDTH = 1.75;
/** A head of two strokes, 7 long and 9 wide, in widths of the line. */
const HEAD = { length: 18 / EDGE_WIDTH, width: 20 / EDGE_WIDTH };
/** Smaller than this on screen, a node has no letters and no name, and no line a type. */
const LEGIBLE = 9;
/** How far out a single loop reaches, in radii of its node: the library's own. */
const LOOP = 4;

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
    context.stroke();
    context.setLineDash([]);
    if (radius < LEGIBLE) continue;
    context.font = `700 11px ${paint.font}`;
    context.fillStyle = node.entity ? paint.ink(node.slot) : paint.muted;
    context.fillText(node.entity ? node.sign : 'id', x, y);
  }
  if (radius < LEGIBLE) return;

  context.font = `600 12px ${paint.font}`;
  for (const { node, x, y } of seen) {
    const half = context.measureText(node.caption).width / 2;
    const top = y + radius + 4;
    const box: Box = [x - half, top, x + half, top + 14];
    if (words.has(box)) continue;
    words.add(box);
    context.globalAlpha = faded(!near || near.nodes.has(node.id));
    over(node.caption, x, top + 7, paint.text);
  }

  context.font = `500 10.5px ${paint.font}`;
  const between = ({ source, target }: { source: string; target: string }) =>
    source < target ? `${source} ${target}` : `${target} ${source}`;
  const pairs = new Map<string, number>();
  for (const edge of drawn.edges) pairs.set(between(edge), (pairs.get(between(edge)) ?? 0) + 1);
  for (const edge of drawn.edges) {
    const data = renderer.getEdgeDisplayData(edge.id) as unknown as Record<string, number>;
    const text = context.measureText(edge.caption).width;
    let middle: { x: number; y: number };
    let angle = 0;
    let along = { x: 0, y: 0 };
    let slack = 0;
    if (edge.source === edge.target) {
      const reach = radius * (data.loopRadius ?? LOOP) * Math.SQRT1_2;
      const { x, y } = at(edge.source);
      middle = { x: x + reach, y: y - reach };
    } else {
      const from = framed(edge.source);
      const to = framed(edge.target);
      // The top of a curve is half as far out as its control point.
      const bend = (pairs.get(between(edge)) ?? 0) > 1 ? (data.curvature ?? 0) / 2 : 0;
      middle = renderer.framedGraphToViewport({
        x: (from.x + to.x) / 2 - (to.y - from.y) * bend,
        y: (from.y + to.y) / 2 + (to.x - from.x) * bend,
      });
      const [a, b] = [at(edge.source), at(edge.target)];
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
  }
  return document.scrollingElement;
}

/** Writes what the shapes are filled with: a placeholder is the canvas. */
function paintOn(drawing: Drawing, drawn: Drawn, paint: Paint, stress: Stress): void {
  const { colours, canvas, accent } = paint;
  const fresh = mapGraph(drawn, colours);
  const near = stress.chosen && related(drawn, stress.chosen);
  // The shapes read more than the mapping writes.
  const shapes = drawing as unknown as MultiDirectedGraph<
    Record<string, unknown>,
    Record<string, unknown>
  >;
  shapes.updateEachNodeAttributes(
    (id, attributes) => {
      const full = fresh.getNodeAttribute(id, 'color');
      const color = near && !near.nodes.has(id) ? mix(full, canvas, DIM) : full;
      return Object.assign(attributes, { color, fill: attributes.ring ? canvas : color });
    },
    { attributes: ['color', 'fill'] },
  );
  shapes.updateEachEdgeAttributes(
    (id, attributes) => {
      const plain = fresh.getEdgeAttribute(id, 'color');
      const lit =
        near?.edges.has(id) ||
        (stress.hovered !== undefined &&
          (shapes.source(id) === stress.hovered || shapes.target(id) === stress.hovered));
      const color = lit ? accent : near ? mix(plain, canvas, DIM) : plain;
      const head = attributes.arrow ? 'chevron' : 'none';
      return Object.assign(attributes, { color, head, width: lit ? 3 : EDGE_WIDTH });
    },
    { attributes: ['color', 'head', 'width'] },
  );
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
): View {
  let now = paint();
  const stress: Stress = {};
  const drawing = mapGraph(drawn, now.colours, kept);
  const size = drawn.nodes.length < SMALL_FROM ? RADIUS : SMALL;
  drawing.updateEachNodeAttributes((_id, attributes) => Object.assign(attributes, { size }));
  paintOn(drawing, drawn, now, stress);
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
        backdropVisibility: 'hidden',
      },
      edges: {
        size: { attribute: 'width' },
        color: { attribute: 'color' },
        head: { attribute: 'head' },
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
  renderer.on('afterRender', () => write(sheet, renderer as unknown as Sigma, drawn, now, stress));
  renderer.refresh();

  /** Painted again for what stands out now. */
  const restress = () => {
    paintOn(drawing, drawn, now, stress);
    renderer.refresh();
  };
  renderer.on('clickNode', ({ node }) => picked?.({ kind: 'node', id: node }));
  renderer.on('clickEdge', ({ edge }) => picked?.({ kind: 'edge', id: edge }));
  renderer.on('clickStage', () => picked?.(undefined));
  const hover = (node: string | undefined) => {
    stress.hovered = node;
    container.classList.toggle('graph-over', node !== undefined);
    restress();
  };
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
  const touch = (event: PointerEvent) => {
    if (event.pointerType !== 'touch') return;
    const was = fingers.get(event.pointerId);
    if (event.type === 'pointerup' || event.type === 'pointercancel') {
      fingers.delete(event.pointerId);
      return;
    }
    fingers.set(event.pointerId, { x: event.clientX, y: event.clientY });
    if (event.type !== 'pointermove' || !was) return;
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

  const frame: View['frame'] = (insets) => {
    framed = insets;
    const { top, right, bottom, left } = insets;
    const { clientWidth: width, clientHeight: height } = container;
    const nodes = drawing.mapNodes((_id, at) => at);
    const xs = nodes.map((at) => at.x);
    const ys = nodes.map((at) => at.y);
    const [wide, high] = [width - left - right, height - top - bottom];
    const [x0, x1] = [Math.min(...xs), Math.max(...xs)];
    const [y0, y1] = [Math.min(...ys), Math.max(...ys)];
    // Units of the graph in one pixel: one, unless the drawing is larger than the room.
    const scale = Math.max(1, (x1 - x0) / wide, (y1 - y0) / high);
    const from = (x0 + x1) / 2 - (left + wide / 2) * scale;
    const upper = (y0 + y1) / 2 + (top + high / 2) * scale;
    renderer.setSetting('stagePadding', 0);
    renderer.setCustomBBox({
      x: [from, from + width * scale],
      y: [upper - height * scale, upper],
    });
    drawing.updateEachNodeAttributes((_id, attributes) =>
      Object.assign(attributes, { size: size / scale }),
    );
    renderer.refresh();
  };

  // The library hears the window alone, and a drawer narrows the container without it. Refitted as
  // at a layout step: by the camera being left alone, so that a reader's own zoom is kept.
  let framed: Parameters<View['frame']>[0] | undefined;
  const sized = new ResizeObserver(() => {
    // Not while there is no box, which the library refuses.
    if (container.clientWidth === 0 || container.clientHeight === 0) return;
    renderer.resize();
    // A settled drawing is fitted to its new box, its circles smaller where it has less room.
    if (framed) frame(framed);
    renderer.refresh();
  });
  sized.observe(container);

  let live = true;
  const kill = () => {
    if (!live) return;
    live = false;
    sized.disconnect();
    container.removeEventListener('wheel', zoom);
    for (const type of touches) container.removeEventListener(type, touch);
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
      paintOn(drawing, drawn, now, stress);
    },
    zoom: (by) => cameraNow().setState({ ratio: cameraNow().getState().ratio * by }),
    fit: () => cameraNow().setState({ x: 0.5, y: 0.5, ratio: 1, angle: 0 }),
    pan,
    frame,
    choose: (next) => {
      stress.chosen = next;
      restress();
    },
    camera: () => renderer.getCamera().getState(),
    kill,
  };
}
