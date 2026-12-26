import { type Cell, decodeCell, decodeResponse, type Plan, type PlanNode } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { cellJson, LINE, lineAt, lineCount, lineShown, planLines } from '../src/format/json.ts';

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
    const count = lineCount(table.rows.length, true);
    const lines = Array.from({ length: count }, (_, at) => lineAt(table, at, table.rows.length));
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

describe('a table that is still growing', () => {
  it('has no closing line, and a comma after its last row too', () => {
    const table = { columns: ['a'], rows: [[int(1)], [int(2)]] };
    const count = lineCount(table.rows.length, false);
    const lines = Array.from({ length: count }, (_, at) =>
      lineAt(table, at, Number.POSITIVE_INFINITY),
    );
    expect(lines).toEqual(['{"columns":["a"],"rows":[', '[1],', '[2],']);
  });
});

describe('a line as it is drawn', () => {
  /** An integer that says how often it was read to be spelled. */
  const counted = () => {
    const seen = { times: 0 };
    const cell: Cell = {
      type: 'int',
      get value() {
        seen.times++;
        return 7;
      },
    };
    return { cell, seen };
  };
  const running = Number.POSITIVE_INFINITY;

  it('is spelled once for its row, whether the run goes on or has ended', () => {
    const [one, two] = [counted(), counted()];
    const table = { columns: ['a'], rows: [[one.cell], [two.cell]] };
    expect(lineShown(table, 2, running)).toEqual({ shown: '[7],', more: 0 });
    const times = two.seen.times;
    expect(times).toBeGreaterThan(0);
    // The end of the run takes the comma of the last row away, and spells nothing again.
    expect(lineShown(table, 2, 2)).toEqual({ shown: '[7]', more: 0 });
    expect(lineShown(table, 2, running)).toEqual({ shown: '[7],', more: 0 });
    expect(two.seen.times).toBe(times);
    expect(one.seen.times).toBe(0);
  });

  it('is its own row’s, between the line of the names and the end', () => {
    const table = { columns: ['a'], rows: [[int(1)], [int(2)]] };
    const drawn = Array.from({ length: 4 }, (_, at) => lineShown(table, at, 2).shown);
    expect(drawn).toEqual(['{"columns":["a"],"rows":[', '[1],', '[2]', ']}']);
    expect(lineShown(table, 2, 2).shown).toBe('[2]');
  });

  it('counts its comma among what is left unsaid when it is cut', () => {
    const table = { columns: ['a'], rows: [['x'.repeat(LINE)], ['y']] };
    const whole = lineAt(table, 1, 2);
    const drawn = lineShown(table, 1, 2);
    expect(drawn).toEqual({ shown: whole.slice(0, LINE), more: whole.length - LINE });
    expect(lineShown(table, 1, 1)).toEqual({ shown: drawn.shown, more: drawn.more - 1 });
  });
});

describe('a plan as lines of JSON', () => {
  /** What the decoder makes of the lines, put into an answer as its plan. */
  const read = (lines: string[]) => {
    const body = `{"kind":"plan","plan":${lines.join('\n')}}`;
    const { body: found } = decodeResponse(`{"format_version":3,"body":${body}}`);
    return found.kind === 'plan' ? found.plan : undefined;
  };
  const operator = (
    name: string,
    profile: PlanNode['profile'],
    children: PlanNode[] = [],
  ): PlanNode => ({ id: 18446744073709551615n, name, args: [], children, profile });
  const counted = { rows: 9007199254740993n, work: 0n, timeCoarse: '12345678901234567890' };

  it.each<[string, PlanNode['profile']]>([
    ['explained', null],
    ['profiled', counted],
  ])('reads back as the plan it was, %s, with two segments and two children', (_, profile) => {
    const scan = { ...operator('Scan', profile), args: [{ name: 'label', value: '"a"\n' }] };
    const root = operator('Join', profile, [scan, operator('Seek', profile)]);
    const plan: Plan = { segments: [root, operator('Project', profile)] };
    expect(read(planLines(plan))).toEqual(plan);
  });

  it('has the counters within what a line draws, however long the arguments', () => {
    const args = [{ name: 'clause', value: 'x'.repeat(20_000) }];
    const lines = planLines({ segments: [{ ...operator('Scan', counted), args }] });
    expect(lines[1]?.slice(0, 10_000)).toContain(
      '"profile":{"rows":9007199254740993,"work":0,"time_coarse":"12345678901234567890"}',
    );
  });

  it('has a line to open an operator, its children under it, and one to close', () => {
    const plan: Plan = { segments: [operator('A', null, [operator('B', counted)])] };
    expect(planLines(plan)).toEqual([
      '{"segments":[',
      '  {"id":18446744073709551615,"name":"A","args":[],"children":[',
      '    {"id":18446744073709551615,"name":"B","profile":{"rows":9007199254740993,"work":0,"time_coarse":"12345678901234567890"},"args":[],"children":[]}',
      '  ]}',
      ']}',
    ]);
  });
});
