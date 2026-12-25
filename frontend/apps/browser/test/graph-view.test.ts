import type { Cell } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import type { Table } from '../src/format/json.ts';
import {
  colours,
  drawnText,
  graphInSlices,
  graphOf,
  named,
  offersGraph,
} from '../src/views/graph-view.tsx';

const node = (id: string, name?: Cell): Cell => ({
  type: 'node',
  db: 'd',
  id,
  labels: [],
  props: new Map(name === undefined ? [] : [['name', name]]),
});
const table = (...cells: Cell[]): Table => ({ columns: ['n'], rows: cells.map((cell) => [cell]) });

describe('whether a result has a drawing', () => {
  it('is looked for once for a table, among its first rows alone', () => {
    let read = 0;
    const rows = new Proxy([[1], [node('1')]] as Cell[][], {
      get(target, key, receiver) {
        if (key === '0') read++;
        return Reflect.get(target, key, receiver);
      },
    });
    const held = { columns: ['n'], rows };
    expect([offersGraph(held, 2), offersGraph(held, 2)]).toEqual([true, true]);
    expect(read).toBe(1);
    expect(offersGraph(table('x', node('1')), 1)).toBe(false);
  });
});

describe('a caption', () => {
  const captions = (...cells: Cell[]) =>
    graphOf(table(...cells), cells.length).nodes.map((each) => each.caption);

  it('is the name where that is a text, else the id', () => {
    expect(captions(node('1', 'Ada'), node('2'), node('3', { type: 'int', value: 36 }))).toEqual([
      'Ada',
      '2',
      '3',
    ]);
  });

  it('is the id where the name is blank', () => {
    expect(captions(node('1', ''), node('2', ' \n\t'))).toEqual(['1', '2']);
  });

  it('shows controls as their escapes', () => {
    expect(captions(node('1', 'a\u202eb\nc'))).toEqual(['a\\u202Eb\\u000Ac']);
  });

  it('is no longer than 40 characters, the escapes of a text counted', () => {
    expect(drawnText('x'.repeat(40))).toBe('x'.repeat(40));
    expect(drawnText('x'.repeat(100_000))).toBe(`${'x'.repeat(39)}…`);
    expect(drawnText('\u202e'.repeat(10))).toHaveLength(40);
  });

  it('of a placeholder is its id, bounded like any other text', () => {
    const long = '9'.repeat(100);
    const paths: Cell = { type: 'path', db: 'd', nodes: [long], edges: [] };
    expect(captions(paths)).toEqual([`${'9'.repeat(39)}…`]);
  });

  it('of a placeholder edge is its id, escaped', () => {
    const paths: Cell = { type: 'path', db: 'd', nodes: ['1', '2'], edges: ['a\u202eb'] };
    expect(graphOf(table(paths), 1).edges.map((each) => each.caption)).toEqual(['a\\u202Eb']);
  });
});

describe('the colours of a drawing', () => {
  const given = colours((name) => name);

  it('are one for each of six labels in turn, then grey, as is a node with none', () => {
    const labels = ['a', 'b', 'a', 'c', 'd', 'e', 'f', 'g', undefined, 'b'];
    expect(labels.map((label) => given.label(label))).toEqual(
      [1, 2, 1, 3, 4, 5, 6, 0, 0, 2].map((at) => `--graph-n${at}`),
    );
    expect([given.placeholder, given.edge]).toEqual(['--graph-n0', '--graph-edge']);
  });
});

describe('the name of a drawing', () => {
  it('counts what is drawn', () => {
    const drawn = graphOf(table(node('1'), node('2')), 2);
    expect(named(drawn)).toBe(
      'Graph of 2 nodes and 0 relationships. The Table view holds the same information.',
    );
  });
});

describe('a model built in slices', () => {
  const many = table(...Array.from({ length: 1_000 }, (_, at) => node(`${at}`)));
  /** A clock by which a slice is over at every asking. */
  const hurried = () => {
    let at = 0;
    return () => (at += 60);
  };

  it('gives its turn to what was asked before it ends', async () => {
    const order: string[] = [];
    setTimeout(() => order.push('click'), 0);
    const drawn = await graphInSlices(many, 1_000, new AbortController().signal, hurried());
    order.push('built');
    expect(order).toEqual(['click', 'built']);
    expect(drawn).toEqual(graphOf(many, 1_000));
  });

  it('comes to nothing once it is stopped between two', async () => {
    const stopped = new AbortController();
    setTimeout(() => stopped.abort(), 0);
    expect(await graphInSlices(many, 1_000, stopped.signal, hurried())).toBeUndefined();
  });
});
