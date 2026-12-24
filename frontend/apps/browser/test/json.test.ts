import { type Cell, decodeCell } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { cellJson, lineAt, lineCount } from '../src/format/json.ts';

const DB = '0123456789abcdef0123456789abcdef';
const int = (value: number | bigint): Cell => ({ type: 'int', value });
const float = (text: string): Cell => ({ type: 'float', text });
const map = (entries: [string, Cell][]): Cell => ({ type: 'map', entries: new Map(entries) });

describe('a value as JSON', () => {
  it.each<[string, Cell, string]>([
    ['null', null, 'null'],
    ['a truth', false, 'false'],
    ['a string', 'a"\n', '"a\\"\\n"'],
    ['an integer', int(-7), '-7'],
    ['the largest integer', int(9223372036854775807n), '{"$grax":"int","v":"9223372036854775807"}'],
    ['a whole float', float('1.0'), '1.0'],
    ['a small float', float('1e-7'), '1e-7'],
    ['a negative zero', float('-0'), '{"$grax":"f64","v":"-0"}'],
    ['no number', float('nan'), '{"$grax":"f64","v":"nan"}'],
    ['an infinity', float('-inf'), '{"$grax":"f64","v":"-inf"}'],
    [
      'bytes',
      { type: 'bytes', value: new Uint8Array([0, 255, 16]) },
      '{"$grax":"bytes","v":"AP8Q"}',
    ],
    ['a list', [int(1), ['b']], '[1,["b"]]'],
    ['a map', map([['k', null]]), '{"k":null}'],
    ['a map with a reserved key', map([['$grax', 'x']]), '{"$grax":"map","v":{"$grax":"x"}}'],
  ])('spells %s as the wire does, and reads back', (_, cell, spelled) => {
    expect(cellJson(cell)).toBe(spelled);
    expect(decodeCell(spelled)).toEqual(cell);
  });

  it('spells a node, an edge and a path with all they hold', () => {
    const props = new Map<string, Cell>([['$grax', int(1n << 60n)]]);
    const entities: Cell[] = [
      { type: 'node', db: DB, id: '18446744073709551615', labels: ['A', 'B'], props },
      { type: 'edge', db: DB, id: '2', relationshipType: 'R', src: '3', dst: '4', props },
      { type: 'path', db: DB, nodes: ['1', '2'], edges: ['3'] },
    ];
    for (const entity of entities) expect(decodeCell(cellJson(entity))).toEqual(entity);
    expect(cellJson(entities[0] as Cell)).toContain(
      '"id":"18446744073709551615","labels":["A","B"]',
    );
  });

  it('lays a table out as its columns, a line for each row and the end', () => {
    const table = {
      columns: ['a', 'b"'],
      rows: [
        [int(1), 'x'],
        [null, true],
      ],
    };
    const lines = Array.from({ length: lineCount(table) }, (_, at) => lineAt(table, at));
    expect(lines).toEqual(['{"columns":["a","b\\""],"rows":[', '[1,"x"],', '[null,true]', ']}']);
    expect(JSON.parse(lines.join(''))).toEqual({
      columns: table.columns,
      rows: [
        [1, 'x'],
        [null, true],
      ],
    });
  });
});
