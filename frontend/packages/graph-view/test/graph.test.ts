import type { Cell } from '@grax/wire';
import { describe, expect, it, vi } from 'vitest';
import { type Colours, EDGE_SIZE, mapGraph, NODE_SIZE, seedPosition } from '../src/graph.ts';
import { drawnGraph, MAX_NODES } from '../src/limits.ts';
import { buildGraph, type EdgeCell, type NodeCell } from '../src/model.ts';

const db = '0'.repeat(32);
const node = (id: string, ...labels: string[]): NodeCell => ({
  type: 'node',
  db,
  id,
  labels,
  props: new Map(),
});
const edge = (id: string, src: string, dst: string): EdgeCell => ({
  type: 'edge',
  db,
  id,
  relationshipType: 'R',
  src,
  dst,
  props: new Map(),
});
const colours: Colours = {
  label: (label) => `label:${label}`,
  placeholder: 'placeholder',
  edge: 'edge',
};
const drawn = (...cells: Cell[]) =>
  drawnGraph(buildGraph([cells]), (entity) => `caption ${entity.type} ${entity.id}`);

describe('mapGraph', () => {
  it('gives a full node the colour of its first label and the caption it was given', () => {
    const drawing = mapGraph(drawn(node('1', 'A', 'B'), node('2')), colours);
    expect(drawing.getNodeAttributes('1')).toEqual({
      ...seedPosition(0),
      size: NODE_SIZE,
      color: 'label:A',
      label: 'caption node 1',
      ring: false,
    });
    expect(drawing.getNodeAttribute('2', 'color')).toBe('label:undefined');
  });

  it('asks for label colours of full nodes only, in node order', () => {
    const label = vi.fn(() => 'c');
    mapGraph(drawn(node('5', 'B'), edge('1', '5', '9'), node('3', 'A'), node('4')), {
      ...colours,
      label,
    });
    expect(label.mock.calls).toEqual([['B'], ['A'], [undefined]]);
  });

  it('makes a placeholder node a ring that shows its id, in its own colour', () => {
    const drawing = mapGraph(drawn(edge('1', '8', '9')), colours);
    expect(drawing.getNodeAttributes('8')).toEqual({
      ...seedPosition(0),
      size: NODE_SIZE,
      color: 'placeholder',
      label: '8',
      ring: true,
    });
  });

  it('points a full edge from its source, and gives a path edge no arrow', () => {
    const drawing = mapGraph(
      drawn(edge('1', '8', '9'), { type: 'path', db, nodes: ['9', '7'], edges: ['2'] }),
      colours,
    );
    expect(drawing.extremities('1')).toEqual(['8', '9']);
    expect(drawing.isDirected('1')).toBe(true);
    expect(drawing.getEdgeAttributes('1')).toEqual({
      size: EDGE_SIZE,
      color: 'edge',
      label: 'caption edge 1',
      arrow: true,
    });
    expect(drawing.extremities('2')).toEqual(['9', '7']);
    expect(drawing.getEdgeAttributes('2')).toEqual({
      size: EDGE_SIZE,
      color: 'edge',
      label: '2',
      arrow: false,
    });
  });

  it('keeps self-loops, parallel edges, and equal node and edge ids', () => {
    const drawing = mapGraph(
      drawn(
        node('1'),
        node('2'),
        edge('1', '1', '2'),
        edge('2', '1', '2'),
        edge('3', '2', '1'),
        edge('4', '1', '1'),
      ),
      colours,
    );
    expect(drawing.nodes()).toEqual(['1', '2']);
    expect(drawing.edges()).toEqual(['1', '2', '3', '4']);
    expect(drawing.extremities('3')).toEqual(['2', '1']);
    expect(drawing.extremities('4')).toEqual(['1', '1']);
  });

  it('keeps apart ids that a number would merge', () => {
    const [even, odd] = ['9007199254740992', '9007199254740993'];
    const drawing = mapGraph(
      drawn(node(even, 'A'), node(odd, 'B'), edge(even, even, odd), edge(odd, odd, even)),
      colours,
      new Map([[odd, { x: 1, y: 2 }]]),
    );
    expect(drawing.nodes()).toEqual([even, odd]);
    expect(drawing.edges()).toEqual([even, odd]);
    expect(drawing.extremities(odd)).toEqual([odd, even]);
    expect(drawing.getNodeAttributes(even)).toMatchObject({ ...seedPosition(0), color: 'label:A' });
    expect(drawing.getNodeAttributes(odd)).toMatchObject({ x: 1, y: 2, color: 'label:B' });
  });

  it('puts a node where an earlier layout left it, and seeds the rest by its place', () => {
    const kept = new Map([['2', { x: 3, y: -4 }]]);
    const drawing = mapGraph(drawn(node('1'), node('2'), node('3')), colours, kept);
    const at = (id: string) => [
      drawing.getNodeAttribute(id, 'x'),
      drawing.getNodeAttribute(id, 'y'),
    ];
    expect(at('2')).toEqual([3, -4]);
    expect(at('1')).toEqual(Object.values(seedPosition(0)));
    expect(at('3')).toEqual(Object.values(seedPosition(2)));
  });
});

describe('seedPosition', () => {
  it('puts no two of all the nodes that can be drawn near each other', () => {
    const seeds = Array.from({ length: MAX_NODES }, (_, at) => seedPosition(at));
    let nearest = Number.POSITIVE_INFINITY;
    for (const [at, a] of seeds.entries()) {
      for (const b of seeds.slice(at + 1)) {
        nearest = Math.min(nearest, Math.hypot(a.x - b.x, a.y - b.y));
      }
    }
    expect(nearest).toBeGreaterThan(1);
  });

  it('uses no chance and no clock', () => {
    const chance = vi.spyOn(Math, 'random');
    const clock = vi.spyOn(Date, 'now');
    const first = mapGraph(drawn(node('1'), node('2')), colours).export();
    expect(mapGraph(drawn(node('1'), node('2')), colours).export()).toEqual(first);
    expect(chance).not.toHaveBeenCalled();
    expect(clock).not.toHaveBeenCalled();
    vi.restoreAllMocks();
  });
});
