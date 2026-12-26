import { type Cell, decodeCell } from '@grax/wire';
import { describe, expect, it, vi } from 'vitest';
import { jsonBlob } from '../src/format/download-json.ts';
import type { Table } from '../src/format/json.ts';

const DB = '0123456789abcdef0123456789abcdef';
const int = (value: number | bigint): Cell => ({ type: 'int', value });
const float = (text: string): Cell => ({ type: 'float', text });
const map = (entries: [string, Cell][]): Cell => ({ type: 'map', entries: new Map(entries) });

/** The whole file read by the wire's strict reader, as a value of its own. */
const reread = async (table: Table) => decodeCell(await jsonBlob(table).text());
const asCell = ({ columns, rows }: Table) =>
  map([
    ['columns', columns],
    ['rows', rows],
  ]);

const props = new Map<string, Cell>([['$grax', int(1n << 60n)]]);
const KINDS: [string, Cell][] = [
  ['null', null],
  ['true', true],
  ['false', false],
  ['an empty string', ''],
  ['a string no formula rule touches', '=1,"x"\r\n\t'],
  ['a small integer', int(-7)],
  ['the largest integer', int(9223372036854775807n)],
  ['the smallest integer', int(-9223372036854775808n)],
  ['a whole float', float('1.0')],
  ['a zero float', float('0.0')],
  ['a negative zero', float('-0')],
  ['a float with an exponent', float('1e3')],
  ['no number', float('nan')],
  ['an infinity', float('inf')],
  ['a negative infinity', float('-inf')],
  ['bytes', { type: 'bytes', value: new Uint8Array([0, 255, 16]) }],
  ['no bytes', { type: 'bytes', value: new Uint8Array() }],
  ['a list', [int(1), [float('-0')], []]],
  [
    'a map',
    map([
      ['k', null],
      ['__proto__', int(1)],
    ]),
  ],
  ['a map with a reserved key', map([['$grax', 'x']])],
  ['a node', { type: 'node', db: DB, id: '18446744073709551615', labels: ['A', 'B'], props }],
  [
    'a relationship',
    { type: 'edge', db: DB, id: '2', relationshipType: 'R', src: '3', dst: '4', props },
  ],
  ['a path', { type: 'path', db: DB, nodes: ['1', '2'], edges: ['3'] }],
];

/** How many parts the file's `Blob` is made of. */
function partsOf(make: () => void): number[] {
  const made: number[] = [];
  vi.stubGlobal(
    'Blob',
    class {
      constructor(parts: unknown[]) {
        made.push(parts.length);
      }
    },
  );
  try {
    make();
  } finally {
    vi.unstubAllGlobals();
  }
  return made;
}

describe('a result as JSON', () => {
  it.each(KINDS)('reads back %s as the same value and type', async (_, cell) => {
    const table = { columns: ['c'], rows: [[cell]] };
    expect(await reread(table)).toStrictEqual(asCell(table));
  });

  it('keeps the columns, the order of the rows and of the cells', async () => {
    const table = {
      columns: ['=a', 'b"', 'b"'],
      rows: [
        [int(1), 'x', null],
        [float('1.0'), float('1e3'), float('0.0')],
        [null, null, int(1)],
      ],
    };
    expect(await reread(table)).toStrictEqual(asCell(table));
  });

  it('is the columns, a line for each row and the end', async () => {
    const blob = jsonBlob({ columns: ['a'], rows: [[float('1.0')], [float('-0')]] });
    expect(blob.type).toBe('application/json');
    expect(await blob.text()).toBe(
      '{"columns":["a"],"rows":[\n[1.0],\n[{"$grax":"f64","v":"-0"}]\n]}\n',
    );
  });

  it('is whole with no rows', async () => {
    expect(await jsonBlob({ columns: ['a'], rows: [] }).text()).toBe(
      '{"columns":["a"],"rows":[\n]}\n',
    );
  });

  it('is made of a part for each record, never joined', () => {
    const rows = [[int(1)], [int(2)], [int(3)]];
    expect(partsOf(() => jsonBlob({ columns: ['c'], rows }))).toEqual([rows.length + 2]);
  });
});
