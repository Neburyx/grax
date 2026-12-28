/** ForceAtlas2 in a worker loaded from a file, in large steps with a message after each. */
import Graph from 'graphology';
import forceAtlas2 from 'graphology-layout-forceatlas2';

export type Placed = Record<string, { x: number; y: number }>;
export type Order = { nodes: Placed; edges: [string, string][] };
export type Step = { done: boolean; positions: Placed };

const STEPS = 5;
const ITERATIONS = 20;

self.onmessage = ({ data }: MessageEvent<Order>) => {
  const graph = new Graph({ type: 'directed', multi: true, allowSelfLoops: true });
  for (const [id, at] of Object.entries(data.nodes)) graph.addNode(id, { ...at });
  for (const [source, target] of data.edges) graph.addEdge(source, target);
  const settings = { ...forceAtlas2.inferSettings(graph), barnesHutOptimize: true };
  for (let step = 1; step <= STEPS; step++) {
    forceAtlas2.assign(graph, { iterations: ITERATIONS, settings });
    const positions: Placed = {};
    graph.forEachNode((id, { x, y }) => {
      positions[id] = { x, y };
    });
    self.postMessage({ done: step === STEPS, positions } satisfies Step);
  }
};
