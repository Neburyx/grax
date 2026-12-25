/**
 * The drawing engine by itself, for the browser tests: a self-loop, a parallel pair and a
 * placeholder ring at fixed places, and a layout of the same graph in a worker.
 */
import Graph from 'graphology';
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
import type { Order, Step } from './graph.worker.ts';

/**
 * A ring inside the node's edge, coloured by the node: the core has a fill layer only. Three pixels
 * wide, and on a small node no more than a share of its radius, so that it stays hollow.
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

const BLUE = '#1f5fd0';
const RED = '#d0342c';
const GREEN = '#0a8f3c';
const GREY = '#707070';
const WHITE = '#ffffff';
const NODES = {
  a: { x: 0, y: 0, color: BLUE, ringColor: BLUE, label: 'a' },
  b: { x: 10, y: 0, color: BLUE, ringColor: BLUE, label: 'b' },
  // A placeholder: the colour of the canvas inside its ring.
  c: { x: 5, y: 6, color: WHITE, ringColor: GREY, label: 'c' },
};
const EDGES: [string, string, string, 'arrow' | 'none'][] = [
  ['a', 'a', GREEN, 'arrow'],
  ['a', 'b', RED, 'arrow'],
  ['a', 'b', RED, 'arrow'],
  ['b', 'c', GREY, 'none'],
];

const status = document.getElementById('status') as HTMLElement;
const container = document.getElementById('graph') as HTMLElement;
// Set through the object model: the policy refuses a style in the markup.
container.style.width = '600px';
container.style.height = '400px';
// Room to scroll, for the gestures.
document.body.style.height = '3000px';

/** Asks before anything of the engine is built, and gives the context straight back. */
function hasWebGL2(): boolean {
  const context = document.createElement('canvas').getContext('webgl2');
  context?.getExtension('WEBGL_lose_context')?.loseContext();
  return context !== null;
}

function draw() {
  const graph = new Graph({ type: 'directed', multi: true, allowSelfLoops: true });
  for (const [id, node] of Object.entries(NODES)) graph.addNode(id, { ...node, size: 16 });
  for (const [source, target, color, head] of EDGES) {
    graph.addEdge(source, target, { color, head, size: 4 });
  }
  const renderer = new Sigma(graph, container, {
    primitives: {
      nodes: {
        variables: { ringColor: { type: 'color', default: GREY } },
        layers: [layerFill(), ring],
      },
      edges: {
        paths: [pathLine(), pathCurved(), pathLoop()],
        extremities: [extremityArrow()],
        layers: [layerPlain()],
      },
    },
    styles: {
      nodes: {
        x: { attribute: 'x' },
        y: { attribute: 'y' },
        size: { attribute: 'size' },
        color: { attribute: 'color' },
        ringColor: { attribute: 'ringColor' },
        label: { attribute: 'label' },
        labelColor: '#000000',
      },
      edges: {
        size: { attribute: 'size' },
        color: { attribute: 'color' },
        head: { attribute: 'head' },
        path: 'straight',
        parallelPath: 'curved',
        selfLoopPath: 'loop',
      },
      stage: { background: WHITE },
    },
    settings: {
      // Never `shared`, which puts a style element into the page.
      gestureTarget: 'page',
      itemSizesReference: 'screen',
      stagePadding: 80,
      // Every label of so small a graph.
      labelDensity: 100,
    },
  });
  const places = Object.entries(NODES).map(([id, at]) => [id, renderer.graphToViewport(at)]);
  container.dataset.places = JSON.stringify(Object.fromEntries(places));
}

/** Arranges a copy, so that what is drawn stays where the tests expect it. */
function arrange(done: () => void) {
  const worker = new Worker(new URL('./graph.worker.ts', import.meta.url), { type: 'module' });
  let steps = 0;
  worker.onmessage = ({ data }: MessageEvent<Step>) => {
    steps += 1;
    if (!data.done) return;
    worker.terminate();
    const moved = Object.entries(NODES).filter(([id, { x, y }]) => {
      const to = data.positions[id];
      return to && Number.isFinite(to.x + to.y) && (to.x !== x || to.y !== y);
    });
    status.textContent = `arranged in ${steps} steps, ${moved.length} moved`;
    done();
  };
  const order: Order = {
    nodes: Object.fromEntries(Object.entries(NODES).map(([id, { x, y }]) => [id, { x, y }])),
    edges: EDGES.map(([source, target]) => [source, target]),
  };
  worker.postMessage(order);
}

if (hasWebGL2()) {
  draw();
  arrange(() => {
    // After the frame that shows the drawing.
    requestAnimationFrame(() =>
      requestAnimationFrame(() => {
        document.documentElement.dataset.ready = '';
      }),
    );
  });
} else {
  status.textContent = 'the drawing is not available';
}
