import type { Cell } from '@grax/wire';
import { describe, expect, it, vi } from 'vitest';
import { buildGraph, type EdgeCell, graphSteps, hasEntity, type NodeCell } from '../src/model.ts';

const db = '0'.repeat(32);
const node = (id: string, props: [string, Cell][] = []): NodeCell => ({
  type: 'node',
  db,
  id,
  labels: [],
  props: new Map(props),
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
const path = (nodes: string[], edges: string[]): Cell => ({ type: 'path', db, nodes, edges });
const map = (...entries: [string, Cell][]): Cell => ({ type: 'map', entries: new Map(entries) });

const nodes = (...rows: Cell[][]) =>
  [...buildGraph(rows).nodes.values()].map(({ id, entity }) => [id, entity !== null]);
const edges = (...rows: Cell[][]) =>
  [...buildGraph(rows).edges.values()].map(({ id, source, target, entity }) => [
    id,
    source,
    target,
    entity !== null,
  ]);

describe('buildGraph', () => {
  it('takes entities from every cell of every row, two levels deep in lists and maps', () => {
    const rows = [
      [node('1'), [[node('2')], map(['a', map(['b', node('3')])])]],
      [map(['list', [edge('7', '1', '2')]]), node('4')],
    ];
    expect(nodes(...rows)).toEqual([
      ['1', true],
      ['2', true],
      ['3', true],
      ['4', true],
    ]);
    expect(edges(...rows)).toEqual([['7', '1', '2', true]]);
  });

  it('reads no map key and no property as an entity', () => {
    const looks = map(['node', null], ['1', 'node'], ['type', 'node'], ['id', '9']);
    expect(nodes([looks, node('1', [['held', node('5')]])])).toEqual([['1', true]]);
  });

  it('takes nothing from plain values', () => {
    const graph = buildGraph([
      [null, true, '1', { type: 'int', value: 1 }, { type: 'bytes', value: new Uint8Array(1) }],
    ]);
    expect([graph.nodes.size, graph.edges.size, graph.hasPath]).toEqual([0, 0, false]);
  });

  it('keeps node ids and edge ids apart, and draws each once', () => {
    const rows = [[node('1'), edge('1', '1', '1')], [node('1')], [edge('1', '1', '1')]];
    expect(nodes(...rows)).toEqual([['1', true]]);
    expect(edges(...rows)).toEqual([['1', '1', '1', true]]);
  });

  it('keeps the first full entity, and holds the cell itself', () => {
    const first = node('1', [['n', 'first']]);
    const firstEdge = edge('2', '1', '1');
    const graph = buildGraph([
      [first, firstEdge],
      [node('1'), edge('2', '1', '1')],
    ]);
    expect(graph.nodes.get('1')?.entity).toBe(first);
    expect(graph.edges.get('2')?.entity).toBe(firstEdge);
  });

  it('makes a placeholder of a missing edge end', () => {
    expect(nodes([edge('1', '8', '9')])).toEqual([
      ['8', false],
      ['9', false],
    ]);
  });

  it('gives a full node the place where it was first named', () => {
    expect(nodes([edge('1', '8', '9')], [node('3'), node('9')])).toEqual([
      ['8', false],
      ['9', true],
      ['3', true],
    ]);
  });

  it('keeps a full node that a later edge or path names', () => {
    expect(nodes([node('1'), edge('5', '1', '1'), path(['1'], [])])).toEqual([['1', true]]);
  });

  it('puts a placeholder edge between the neighbouring nodes of the path', () => {
    const rows = [[path(['1', '2', '3', '4'], ['10', '11', '12'])]];
    expect(edges(...rows)).toEqual([
      ['10', '1', '2', false],
      ['11', '2', '3', false],
      ['12', '3', '4', false],
    ]);
    expect(nodes(...rows)).toEqual([
      ['1', false],
      ['2', false],
      ['3', false],
      ['4', false],
    ]);
    expect(buildGraph(rows).hasPath).toBe(true);
  });

  it('takes a path of one node', () => {
    expect(nodes([path(['6'], [])])).toEqual([['6', false]]);
    expect(edges([path(['6'], [])])).toEqual([]);
  });

  it('keeps the ends that the first path gave a placeholder edge', () => {
    expect(edges([path(['1', '2'], ['10']), path(['2', '1'], ['10'])])).toEqual([
      ['10', '1', '2', false],
    ]);
  });

  it('turns a placeholder edge into the full one, with its direction, in its place', () => {
    const rows = [[path(['1', '2', '3'], ['10', '11'])], [edge('10', '2', '1')]];
    expect(edges(...rows)).toEqual([
      ['10', '2', '1', true],
      ['11', '2', '3', false],
    ]);
  });

  it('keeps a full edge that a later path names', () => {
    expect(edges([edge('10', '2', '1'), path(['1', '2'], ['10'])])).toEqual([
      ['10', '2', '1', true],
    ]);
  });

  it('takes no end from a second copy of a full edge', () => {
    const rows = [[edge('10', '1', '2')], [edge('10', '8', '9')]];
    expect(nodes(...rows)).toEqual([
      ['1', false],
      ['2', false],
    ]);
    expect(edges(...rows)).toEqual([['10', '1', '2', true]]);
  });

  it('keeps ids beyond the safe integers apart, spelled exactly, in ends and in a path', () => {
    const [a, b, c] = ['9007199254740992', '9007199254740993', '18446744073709551615'];
    const rows = [[edge(c, a, b), path([b, c, a], [a, b])]];
    expect(nodes(...rows)).toEqual([
      [a, false],
      [b, false],
      [c, false],
    ]);
    expect(edges(...rows)).toEqual([
      [c, a, b, true],
      [a, b, c, false],
      [b, c, a, false],
    ]);
  });

  it('follows a path that comes back to a node', () => {
    expect(edges([path(['1', '2', '1', '3'], ['10', '11', '12'])])).toEqual([
      ['10', '1', '2', false],
      ['11', '2', '1', false],
      ['12', '1', '3', false],
    ]);
  });

  it('finds a node sixty levels down', () => {
    let cell: Cell = node('1');
    for (let level = 0; level < 60; level++) cell = level % 2 ? map(['k', cell]) : [cell];
    expect(nodes([cell])).toEqual([['1', true]]);
    expect(hasEntity([[cell]])).toBe(true);
  });

  it('reads only the rows that are there to be read', () => {
    const graph = buildGraph([[node('1')], [node('2')]], 1);
    expect([...graph.nodes.keys()]).toEqual(['1']);
    expect(buildGraph([[node('1')]], 5).nodes.size).toBe(1);
  });
});

describe('hasEntity', () => {
  it('is true of a node, an edge or a path, however deep', () => {
    for (const cell of [node('1'), edge('1', '2', '3'), path(['1'], [])]) {
      expect(hasEntity([[null], ['a', [map(['k', cell])]]])).toBe(true);
    }
  });

  it('is false of plain values, and of rows that are not yet to be read', () => {
    expect(hasEntity([['node', [map(['node', true])]]])).toBe(false);
    expect(hasEntity([[null], [node('1')]], 1)).toBe(false);
  });

  it('stops at the first entity', () => {
    const unread: Cell = {
      type: 'map',
      get entries(): Map<string, Cell> {
        throw new Error('read after the first entity');
      },
    };
    expect(hasEntity([[node('1'), unread], [unread]])).toBe(true);
    expect(hasEntity([[[map(['a', node('1')], ['b', unread]), unread]]])).toBe(true);
  });
});

describe('the scan and the slices', () => {
  it('looks through a result with nothing to draw by no generator', () => {
    const generators = Object.getPrototypeOf(Object.getPrototypeOf((function* () {})()));
    const steps = vi.spyOn(generators, 'next');
    const rows: Cell[][] = Array.from({ length: 100 }, () => ['a', ['b', 'c']]);
    expect(hasEntity(rows)).toBe(false);
    expect(steps).not.toHaveBeenCalled();
    steps.mockRestore();
  });

  it('pauses inside a long path, each 256 of its nodes', () => {
    const nodes = Array.from({ length: 1_000 }, (_, at) => `${at}`);
    const path: Cell = { type: 'path', db: 'd', nodes, edges: nodes.slice(1) };
    const steps = graphSteps([[path]], 1, () => true);
    const built: number[] = [];
    let step = steps.next();
    for (; !step.done; step = steps.next()) built.push(0);
    expect([built.length, step.value.nodes.size]).toEqual([3, 1_000]);
  });
});
