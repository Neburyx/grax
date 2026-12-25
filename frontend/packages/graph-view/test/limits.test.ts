import type { Cell } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { type Caption, drawnGraph, MAX_EDGES, MAX_NODES } from '../src/limits.ts';
import { buildGraph, type EdgeCell, type NodeCell } from '../src/model.ts';

const db = '0'.repeat(32);
const node = (id: number | string): NodeCell => ({
  type: 'node',
  db,
  id: String(id),
  labels: [],
  props: new Map(),
});
const edge = (id: number | string, src: number | string, dst: number | string): EdgeCell => ({
  type: 'edge',
  db,
  id: String(id),
  relationshipType: 'R',
  src: String(src),
  dst: String(dst),
  props: new Map(),
});
const path = (nodes: string[], edges: string[]): Cell => ({ type: 'path', db, nodes, edges });
const range = <T>(length: number, of: (at: number) => T): T[] =>
  Array.from({ length }, (_, at) => of(at));

const caption: Caption = (entity) => `${entity.type} ${entity.id}`;
const draw = (cells: Cell[]) => drawnGraph(buildGraph([cells]), caption);
const counts = (cells: Cell[]) => {
  const drawn = draw(cells);
  return [drawn.nodes.length, drawn.edges.length, drawn.leftOutNodes, drawn.leftOutEdges];
};

describe('drawnGraph', () => {
  it('has the limits of the criterion', () => {
    expect([MAX_NODES, MAX_EDGES]).toEqual([1000, 3000]);
  });

  it('leaves nothing out at the node limit, and one node beyond it', () => {
    expect(counts(range(1000, node))).toEqual([1000, 0, 0, 0]);
    expect(counts(range(1001, node))).toEqual([1000, 0, 1, 0]);
    expect(draw(range(1001, node)).nodes.at(-1)?.id).toBe('999');
  });

  it('leaves nothing out at the edge limit, and one edge beyond it', () => {
    const edges = (length: number) => [node(0), ...range(length, (at) => edge(at, 0, 0))];
    expect(counts(edges(3000))).toEqual([1, 3000, 0, 0]);
    expect(counts(edges(3001))).toEqual([1, 3000, 0, 1]);
    expect(draw(edges(3001)).edges.at(-1)?.id).toBe('2999');
  });

  it('counts placeholders among the nodes, in the order they were first named', () => {
    const cells = [edge('e', 'ghost', 'ghost'), ...range(1000, node)];
    const drawn = draw(cells);
    expect(drawn.nodes[0]).toEqual({ id: 'ghost', entity: null, caption: 'ghost' });
    expect([drawn.nodes.length, drawn.leftOutNodes]).toEqual([1000, 1]);
  });

  it('does not draw an edge with either end left out, and counts it', () => {
    const cells = [...range(1001, node), edge('a', 1000, 0), edge('b', 0, 1000), edge('c', 0, 999)];
    expect(draw(cells).edges.map(({ id }) => id)).toEqual(['c']);
    expect(counts(cells)).toEqual([1000, 1, 1, 2]);
  });

  it('gives the edge limit to edges that can be drawn', () => {
    const cells = [
      ...range(1001, node),
      edge('out', 0, 1000),
      ...range(3000, (at) => edge(at, 0, 1)),
    ];
    expect(counts(cells)).toEqual([1000, 3000, 1, 1]);
  });

  it('captions full entities by the caller, and placeholders by their id', () => {
    const drawn = draw([node(1), edge(5, 1, 2), path(['2', '3'], ['6'])]);
    expect(drawn.nodes.map((each) => each.caption)).toEqual(['node 1', '2', '3']);
    expect(drawn.edges.map((each) => [each.caption, each.arrow, each.source, each.target])).toEqual(
      [
        ['edge 5', true, '1', '2'],
        ['6', false, '2', '3'],
      ],
    );
  });

  it('asks for no caption of what is not drawn', () => {
    const asked: string[] = [];
    const cells = [...range(1001, node), ...range(3001, (at) => edge(at, 0, 1))];
    drawnGraph(buildGraph([cells]), (entity) => {
      asked.push(entity.id);
      return '';
    });
    expect(asked.length).toBe(4000);
  });

  it('says paths only when there is a path and no full node anywhere', () => {
    const one = path(['1', '2'], ['5']);
    expect(draw([one]).pathsOnly).toBe(true);
    expect(draw([one, edge(5, 1, 2)]).pathsOnly).toBe(true);
    expect(draw([one, node(9)]).pathsOnly).toBe(false);
    expect(draw([edge(5, 1, 2)]).pathsOnly).toBe(false);
    expect(draw([]).pathsOnly).toBe(false);
  });

  it('sees a full node that is left out when it says paths only', () => {
    const long = path(range(1001, String), range(1000, String));
    expect(draw([long]).pathsOnly).toBe(true);
    expect(draw([long, node('late')]).pathsOnly).toBe(false);
    expect(draw([long, node('late')]).leftOutNodes).toBe(2);
  });

  it('counts every id of a very large result of paths', () => {
    // 100,000 paths of three steps each, sharing no id.
    const paths = range(100_000, (at) =>
      path(
        range(4, (step) => String(at * 4 + step)),
        range(3, (step) => String(at * 3 + step)),
      ),
    );
    expect(counts(paths)).toEqual([1000, 750, 399_000, 299_250]);
  });

  it('counts by first label and by type, drawn and all', () => {
    const labelled = (id: number, label: string) => ({ ...node(id), labels: [label, 'Other'] });
    const drawn = draw([
      ...range(MAX_NODES, (at) => labelled(at, 'A')),
      labelled(5000, 'B'),
      edge(1, 0, 1),
      edge(2, 0, 5000),
      edge(3, 0, 9000),
    ]);
    expect([...drawn.labels]).toEqual([
      ['A', { drawn: 1000, all: 1000 }],
      ['B', { drawn: 0, all: 1 }],
    ]);
    expect([...drawn.types]).toEqual([['R', { drawn: 1, all: 3 }]]);
  });
});
