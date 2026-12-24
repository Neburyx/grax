import type { Cell } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { CELL, cellShown, cellText } from '../src/format/value.ts';

const DB = '0123456789abcdef0123456789abcdef';
const int = (value: number | bigint): Cell => ({ type: 'int', value });
const float = (text: string): Cell => ({ type: 'float', text });
const map = (entries: [string, Cell][]): Cell => ({ type: 'map', entries: new Map(entries) });
const node = (labels: string[], entries: [string, Cell][] = []): Cell => ({
  type: 'node',
  db: DB,
  id: '18446744073709551615',
  labels,
  props: new Map(entries),
});
const edge = (relationshipType: string, entries: [string, Cell][] = []): Cell => ({
  type: 'edge',
  db: DB,
  id: '5',
  relationshipType,
  src: '1',
  dst: '2',
  props: new Map(entries),
});

describe('a value in a cell', () => {
  it.each<[string, Cell, string]>([
    ['null', null, 'null'],
    ['a truth', true, 'true'],
    ['the other', false, 'false'],
    ['an integer', int(-7), '-7'],
    ['an integer no number holds', int(9223372036854775807n), '9223372036854775807'],
    ['a whole float', float('1.0'), '1.0'],
    ['a small float', float('1e-7'), '1e-7'],
    ['a negative zero', float('-0'), '-0.0'],
    ['no number', float('nan'), 'NaN'],
    ['an infinity', float('inf'), 'Infinity'],
    ['the other infinity', float('-inf'), '-Infinity'],
    ['bytes', { type: 'bytes', value: new Uint8Array([0, 255, 16]) }, 'bytes AP8Q'],
    ['a list', [int(1), 'a', null, [float('-0')]], '[1, "a", null, [-0.0]]'],
    ['an empty list', [], '[]'],
    ['a map', map([['a_1', 'x']]), '{a_1: "x"}'],
    [
      'a map with keys that are not plain names',
      map([
        ['a b', int(1)],
        ['$grax', int(2)],
        ['1a', int(3)],
        ['\u05d0', int(4)],
        ['', int(5)],
      ]),
      '{"a b": 1, "$grax": 2, "1a": 3, "\u05d0": 4, "": 5}',
    ],
    ['a bare node', node([]), '(18446744073709551615)'],
    [
      'a node',
      node(['A', 'b c'], [['v', int(1n << 60n)]]),
      '(18446744073709551615:A:"b c" {v: 1152921504606846976})',
    ],
    ['a relationship', edge('R'), '[5:R 1 → 2]'],
    ['one with properties', edge('R S', [['k', 'v']]), '[5:"R S" 1 → 2 {k: "v"}]'],
    [
      'a path',
      { type: 'path', db: DB, nodes: ['1', '2'], edges: ['3'] },
      'path nodes 1, 2; relationships 3',
    ],
    [
      'a path of one node',
      { type: 'path', db: DB, nodes: ['1'], edges: [] },
      'path nodes 1; relationships none',
    ],
    ['entities in a list', [node(['A']), edge('R')], '[(18446744073709551615:A), [5:R 1 → 2]]'],
  ])('spells %s', (_, cell, text) => {
    expect(cellText(cell)).toEqual({ text, quoted: true });
  });

  it.each([
    'Ada',
    'a b',
    'nullable',
    'True story',
    '-',
    '1 of 2',
    'v1',
    'say "x"',
    'a [1] (b) {c}',
    'bytesize',
    'pathway',
    '\u05d0\u05d1',
  ])('draws the string %j as it is', (text) => {
    expect(cellText(text)).toEqual({ text, quoted: false });
  });

  it.each([
    '',
    'null',
    'TRUE',
    'false',
    'NaN',
    'Infinity',
    '-Infinity',
    '1',
    '-7',
    '1.5e+3',
    '-0.0',
    ' a',
    'a ',
    'a\nb',
    'a\rb',
    'a\tb',
    '[1, 2]',
    '{a: 1}',
    '(5:A)',
    'bytes AP8=',
    '"1"',
    '""',
    '[1, 2] and more',
    '{a',
    '(a) or (b',
    'bytes of it',
    'path nodes 1',
    '1\u00a0',
    '\u00a0a',
  ])('quotes the string %j, which would be taken for something else', (text) => {
    expect(cellText(text)).toEqual({ text: JSON.stringify(text), quoted: true });
  });
});

describe('a cell as it is drawn', () => {
  it('is spelled once for its row and column, and is its own', () => {
    let reads = 0;
    const counted: Cell = {
      type: 'int',
      get value() {
        reads++;
        return 7;
      },
    };
    const row: Cell[] = [counted, 'x'];
    expect(cellShown(row, 0)).toEqual({ shown: '7', more: 0, quoted: true });
    const times = reads;
    expect(times).toBeGreaterThan(0);
    expect(cellShown(row, 1)).toEqual({ shown: 'x', more: 0, quoted: false });
    expect(cellShown(row, 0).shown).toBe('7');
    expect(reads).toBe(times);
    expect(cellShown(['y'], 0).shown).toBe('y');
  });

  it('is cut before a character that the limit would halve, and keeps the rest whole', () => {
    const row = [`${'x'.repeat(CELL - 1)}\u{1f600}y`];
    const { shown, more } = cellShown(row, 0);
    expect({ shown, more }).toEqual({ shown: 'x'.repeat(CELL - 1), more: 3 });
  });

  it('is its beginning and how much more there is', () => {
    const long = 'x'.repeat(CELL + 5);
    expect(cellShown([long], 0)).toEqual({ shown: long.slice(0, CELL), more: 5, quoted: false });
  });
});

describe('a string in which an escape is typed', () => {
  it('is quoted, and so told from the character that cannot be seen', () => {
    expect(cellText('a\\u202Eb')).toEqual({ text: '"a\\\\u202Eb"', quoted: true });
    expect(cellText('a\u202eb')).toEqual({ text: 'a\u202eb', quoted: false });
    expect(cellText('a\\u20')).toEqual({ text: 'a\\u20', quoted: false });
  });
});
