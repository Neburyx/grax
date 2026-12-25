/** The drawing itself, on a WebGL context. Reached only through `import()`, as it brings Sigma. */
/// <reference path="./events.d.ts" />
import type { MultiDirectedGraph } from 'graphology';
import Sigma from 'sigma';
import {
  extremityArrow,
  type FragmentLayer,
  layerFill,
  layerPlain,
  pathCurved,
  pathLine,
  pathLoop,
} from 'sigma/rendering';
import type { CameraState } from 'sigma/types';
import { type Colours, type Drawing, mapGraph, type Position } from './graph.ts';
import type { Drawn } from './limits.ts';

export type { CameraState };

/** The page's colours, read anew at each draw. */
export type Paint = { colours: Colours; canvas: string; text: string };

export type View = {
  /** What the layout moves. */
  drawing: Drawing;
  /** Takes the colours again; positions and the view stay. */
  repaint: () => void;
  /** Where the reader has zoomed and panned to, to be given to a later drawing. */
  camera: () => CameraState;
  /** Gives back the context and everything that was put into the container. */
  kill: () => void;
};

/**
 * A ring inside the node's edge: three pixels wide, and on a small node no more than a share of its
 * radius, so that it stays hollow.
 */
const ring: FragmentLayer = {
  name: 'ring',
  uniforms: [],
  attributes: [
    {
      name: 'ringColor',
      size: 4,
      type: WebGL2RenderingContext.UNSIGNED_BYTE,
      normalized: true,
      source: 'ringColor',
    },
  ],
  glsl: `vec4 layer_ring(vec4 v_ringColor) {
  float inner = -min(3.0 * context.pixelToUV, 0.3 * context.shapeSize);
  float band = smoothstep(inner - context.aaWidth, inner + context.aaWidth, context.sdf);
  return vec4(v_ringColor.rgb, v_ringColor.a * band);
}`,
};

/** In pixels. Thinner, and a line is hardly seen on the canvas. */
const EDGE_WIDTH = 3;

/** How much of the camera's ratio a pixel of wheel is, and the most one event counts for. */
const WHEEL = 0.004;
const WHEEL_MOST = 100;
/** A wheel that counts in lines, not pixels. */
const LINE_HEIGHT = 16;

/** Writes what the shapes are drawn from: a placeholder is the canvas inside a ring. */
function paintOn(drawing: Drawing, drawn: Drawn, { colours, canvas, text }: Paint): void {
  const fresh = mapGraph(drawn, colours);
  // The shapes read more than the mapping writes.
  const shapes = drawing as unknown as MultiDirectedGraph<
    Record<string, unknown>,
    Record<string, unknown>
  >;
  shapes.updateEachNodeAttributes(
    (id, attributes) => {
      const color = fresh.getNodeAttribute(id, 'color');
      const fill = attributes.ring ? canvas : color;
      return Object.assign(attributes, { color, fill, ringColor: color, labelColor: text });
    },
    { attributes: ['color', 'fill', 'ringColor', 'labelColor'] },
  );
  shapes.updateEachEdgeAttributes(
    (id, attributes) => {
      const color = fresh.getEdgeAttribute(id, 'color');
      return Object.assign(attributes, { color, head: attributes.arrow ? 'arrow' : 'none' });
    },
    { attributes: ['color', 'head'] },
  );
}

/**
 * Draws into `container`, which must have a size. It throws where no drawing can be made. `lost` is
 * called once if the context is taken away; the drawing is then gone, and nothing redraws it.
 */
export function draw(
  container: HTMLElement,
  drawn: Drawn,
  paint: () => Paint,
  kept: ReadonlyMap<string, Position>,
  lost: () => void,
  camera?: CameraState,
): View {
  const drawing = mapGraph(drawn, paint().colours, kept);
  paintOn(drawing, drawn, paint());
  const renderer = new Sigma(drawing, container, {
    primitives: {
      nodes: {
        variables: { ringColor: { type: 'color', default: 'transparent' } },
        layers: [layerFill(), ring],
      },
      edges: {
        paths: [pathLine(), pathCurved(), pathLoop()],
        extremities: [extremityArrow({ lengthRatio: 5, widthRatio: 4 })],
        layers: [layerPlain()],
      },
    },
    styles: {
      nodes: {
        x: { attribute: 'x' },
        y: { attribute: 'y' },
        size: { attribute: 'size' },
        color: { attribute: 'fill' },
        ringColor: { attribute: 'ringColor' },
        label: { attribute: 'label' },
        labelColor: { attribute: 'labelColor' },
      },
      edges: {
        size: EDGE_WIDTH,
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
      stagePadding: 40,
      minCameraRatio: 0.05,
      maxCameraRatio: 20,
    },
  });

  if (camera) renderer.getCamera().setState(camera);

  /** Ctrl or ⌘ with the wheel zooms about the pointer; the browser would zoom the page. */
  const zoom = (event: WheelEvent) => {
    if (!event.ctrlKey && !event.metaKey) return;
    event.preventDefault();
    const box = container.getBoundingClientRect();
    const pixels = event.deltaY * (event.deltaMode === 1 ? LINE_HEIGHT : 1);
    const by = Math.exp(Math.max(-WHEEL_MOST, Math.min(WHEEL_MOST, pixels)) * WHEEL);
    const camera = renderer.getCamera();
    const at = { x: event.clientX - box.left, y: event.clientY - box.top };
    camera.setState(renderer.getViewportZoomedState(at, camera.getState().ratio * by));
  };
  container.addEventListener('wheel', zoom, { passive: false });

  // The library hears the window alone, and a drawer narrows the container without it. Refitted as
  // at a layout step: by the camera being left alone, so that a reader's own zoom is kept.
  const sized = new ResizeObserver(() => {
    // Not while there is no box, which the library refuses.
    if (container.clientWidth === 0 || container.clientHeight === 0) return;
    renderer.resize();
    renderer.refresh();
  });
  sized.observe(container);

  let live = true;
  const kill = () => {
    if (!live) return;
    live = false;
    sized.disconnect();
    container.removeEventListener('wheel', zoom);
    renderer.kill();
  };
  // Killed at once: otherwise the library asks for the context back and redraws by itself.
  renderer.on('webglContextLost', () => {
    kill();
    lost();
  });
  return {
    drawing,
    repaint: () => paintOn(drawing, drawn, paint()),
    camera: () => renderer.getCamera().getState(),
    kill,
  };
}
