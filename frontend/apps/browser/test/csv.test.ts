import type { Cell } from '@grax/wire';
import { describe, expect, it, vi } from 'vitest';
import { csvBlob } from '../src/format/csv.ts';

const DB = '0123456789abcdef0123456789abcdef';
const BOM = '\uFEFF';
const int = (value: number | bigint): Cell => ({ type: 'int', value });
const float = (text: string): Cell => ({ type: 'float', text });

/** The file as its bytes say, the byte-order mark kept. */
const read = async (blob: Blob) =>
  new TextDecoder('utf-8', { ignoreBOM: true, fatal: true }).decode(await blob.arrayBuffer());
/** The record of one row of one cell, without its end. */
async function written(cell: Cell): Promise<string> {
  const file = await read(csvBlob({ columns: ['c'], rows: [[cell]] }));
  return file.slice(`${BOM}c\r\n`.length, -2);
}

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

describe('a result as CSV', () => {
  it('is a byte-order mark, the names and each row, every record ended by CR LF', async () => {
    const blob = csvBlob({
      columns: ['a', 'b'],
      rows: [
        [int(1), 'é'],
        [null, ''],
      ],
    });
    expect(blob.type).toBe('text/csv;charset=utf-8');
    expect([...new Uint8Array(await blob.arrayBuffer())].slice(0, 3)).toEqual([0xef, 0xbb, 0xbf]);
    expect(await read(blob)).toBe(`${BOM}a,b\r\n1,é\r\n,""\r\n`);
  });

  it.each<[string, string]>([
    ['=1+1', "'=1+1"],
    ['+1', "'+1"],
    ['-1', "'-1"],
    ['@SUM(A1)', "'@SUM(A1)"],
    ['\tx', '"\'\tx"'],
    ['\nx', '"\'\nx"'],
    ['\uFF1D1+1', "'\uFF1D1+1"],
    ['\uFF0B1', "'\uFF0B1"],
    ['\uFF0D1', "'\uFF0D1"],
    ['\uFF20SUM(A1)', "'\uFF20SUM(A1)"],
    ['\rx', '"\'\rx"'],
    ['=a,"b"', '"\'=a,""b"""'],
    ['-', "'-"],
  ])('marks the text %j as no formula', async (text, field) => {
    expect(await written(text)).toBe(field);
  });

  it.each(['a=1', ' =1', "'=1", '1-2', 'x@y', 'null', '12', ' a ', '[1]'])(
    'writes the text %j as it is',
    async (text) => {
      expect(await written(text)).toBe(text);
    },
  );

  it.each<[string, string]>([
    ['a,b', '"a,b"'],
    ['a;b', '"a;b"'],
    ['a\tb', '"a\tb"'],
    ['say "hi"', '"say ""hi"""'],
    ['"', '""""'],
    ['a\rb', '"a\rb"'],
    ['a\nb', '"a\nb"'],
    ['a\r\nb', '"a\r\nb"'],
  ])('quotes the text %j', async (text, field) => {
    expect(await written(text)).toBe(field);
  });

  it.each<[string, Cell, string]>([
    ['null', null, ''],
    ['an empty string', '', '""'],
    ['true', true, 'true'],
    ['false', false, 'false'],
    ['a negative integer', int(-7), '-7'],
    ['the smallest integer', int(-9223372036854775808n), '-9223372036854775808'],
    ['a whole float', float('1.0'), '1.0'],
    ['a float with an exponent', float('1e3'), '1e3'],
    ['a negative float', float('-2.5'), '-2.5'],
    ['a negative zero', float('-0'), '-0.0'],
    ['no number', float('nan'), 'NaN'],
    ['an infinity', float('inf'), 'Infinity'],
    ['a negative infinity', float('-inf'), '-Infinity'],
    ['bytes', { type: 'bytes', value: new Uint8Array([0, 255, 16]) }, 'bytes AP8Q'],
    ['a list', [int(-1), '=a'], '"[-1, ""=a""]"'],
    ['a map', { type: 'map', entries: new Map([['k', int(1)]]) }, '{k: 1}'],
    [
      'a node',
      { type: 'node', db: DB, id: '1', labels: ['A'], props: new Map([['n', 'x']]) },
      '"(1:A {n: ""x""})"',
    ],
    [
      'a relationship',
      {
        type: 'edge',
        db: DB,
        id: '5',
        relationshipType: 'R',
        src: '1',
        dst: '2',
        props: new Map(),
      },
      '[5:R 1 → 2]',
    ],
    [
      'a path',
      { type: 'path', db: DB, nodes: ['1', '2'], edges: ['3'] },
      '"path nodes 1, 2; relationships 3"',
    ],
    [
      'a one-node path, quoted for its ";" alone',
      { type: 'path', db: DB, nodes: ['1'], edges: [] },
      '"path nodes 1; relationships none"',
    ],
  ])('writes %s', async (_, cell, field) => {
    expect(await written(cell)).toBe(field);
  });

  it('holds the names of the columns to the same rules', async () => {
    const columns = ['=x', '-1', 'a,b', 'q"', '', 'n'];
    expect(await read(csvBlob({ columns, rows: [] }))).toBe(
      `${BOM}'=x,'-1,"a,b","q""",""` + ',n\r\n',
    );
  });

  it('marks and quotes the names of the columns by the same characters', async () => {
    const columns = ['\nx', '\uFF1Dx', '\uFF0Bx', '\uFF0Dx', '\uFF20x', 'a;b', 'a\tb'];
    expect(await read(csvBlob({ columns, rows: [] }))).toBe(
      `${BOM}"'\nx",'\uFF1Dx,'\uFF0Bx,'\uFF0Dx,'\uFF20x,"a;b","a\tb"\r\n`,
    );
  });

  it('keeps the empty record of a null in one column', async () => {
    const blob = csvBlob({ columns: ['c'], rows: [[null], [int(1)]] });
    expect(await read(blob)).toBe(`${BOM}c\r\n\r\n1\r\n`);
  });

  it('is made of a part for each record, never joined', () => {
    const rows = [[int(1)], [int(2)], [int(3)]];
    expect(partsOf(() => csvBlob({ columns: ['c'], rows }))).toEqual([rows.length + 2]);
  });
});
