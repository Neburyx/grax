import { type Cell, decodeRequest, encodeRequest } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { PARAM_TYPES, type ParamRow, type ParamType, readParams } from '../src/format/params.ts';

const row = (type: ParamType, value: string, name = 'a'): ParamRow => ({ name, type, value });
const int = (value: bigint): Cell => ({ type: 'int', value });
const float = (text: string): Cell => ({ type: 'float', text });
const map = (entries: [string, Cell][]): Cell => ({ type: 'map', entries: new Map(entries) });
const bytes = (...values: number[]): Cell => ({ type: 'bytes', value: new Uint8Array(values) });

function read(rows: ParamRow[]) {
  const result = readParams(rows);
  if ('problem' in result) throw new Error(result.problem.message);
  return result.params;
}

function problemOf(rows: ParamRow[]) {
  const result = readParams(rows);
  if (!('problem' in result)) throw new Error('accepted');
  return result.problem;
}

/** The parameters as the server would read them from the request. */
const arrived = (rows: ParamRow[]) =>
  decodeRequest(
    encodeRequest({
      queryHandle: 'AAAAAAAAAAAAAAAAAAAAAA',
      statement: 'RETURN $a',
      mode: 'auto',
      params: read(rows),
    }),
  ).params;

describe('a parameter arrives with its type and value', () => {
  it.each<[ParamType, string, Cell]>([
    ['null', 'left over', null],
    ['boolean', 'true', true],
    ['boolean', 'false', false],
    ['integer', '0', { type: 'int', value: 0 }],
    ['integer', '-7', { type: 'int', value: -7 }],
    ['integer', '9007199254740993', int(9007199254740993n)],
    ['integer', '9223372036854775807', int(9223372036854775807n)],
    ['integer', '-9223372036854775808', int(-9223372036854775808n)],
    ['float', '1.0', float('1.0')],
    ['float', '1', float('1.0')],
    ['float', '1.50', float('1.50')],
    ['float', '1e3', float('1e3')],
    ['float', '0.0', float('0.0')],
    ['float', '0.000', float('0.000')],
    ['float', '0e5', float('0e5')],
    ['float', '5e-324', float('5e-324')],
    ['list', '[5e-324,0e5,0.000]', [float('5e-324'), float('0e5'), float('0.000')]],
    ['map', '{"__proto__":1}', map([['__proto__', { type: 'int', value: 1 }]])],
    ['float', '-0', float('-0')],
    ['float', '-0.0', float('-0')],
    ['float', '-0e5', float('-0')],
    ['float', 'nan', float('nan')],
    ['float', 'inf', float('inf')],
    ['float', '-inf', float('-inf')],
    ['string', '', ''],
    ['string', ' 1 "x" \t', ' 1 "x" \t'],
    ['string', 'a\r\nb\rc\nd\r\n\r\ne', 'a\nb\nc\nd\n\ne'],
    ['bytes', '', bytes()],
    ['bytes', 'AP8Q', bytes(0, 255, 16)],
    ['list', ' [] ', []],
    [
      'list',
      '[null,true,"a\\r",1.0,[{"$grax":"int","v":"9007199254740993"}]]',
      [null, true, 'a\r', float('1.0'), [int(9007199254740993n)]],
    ],
    ['map', '{}', map([])],
    [
      'map',
      '{"b":{"$grax":"bytes","v":"AA=="},"z":{"$grax":"f64","v":"-0"},"m":{"k":[]}}',
      map([
        ['b', bytes(0)],
        ['z', float('-0')],
        ['m', map([['k', []]])],
      ]),
    ],
    ['map', '{"$grax":"map","v":{"$grax":"x"}}', map([['$grax', 'x']])],
  ])('%s %j, case %#', (type, value, cell) => {
    expect(arrived([row(type, value)])).toStrictEqual(new Map([['a', cell]]));
  });

  it('covers every type', () => {
    expect([...PARAM_TYPES]).toEqual([
      'null',
      'boolean',
      'integer',
      'float',
      'string',
      'bytes',
      'list',
      'map',
    ]);
  });

  it('takes several names, and none', () => {
    const names = ['_', 'A9_', 'a', '__proto__'];
    expect([...read(names.map((name) => row('null', '', name))).keys()]).toEqual(names);
    expect(read([])).toEqual(new Map());
    expect(arrived([row('string', 'kept', '__proto__')])).toStrictEqual(
      new Map([['__proto__', 'kept']]),
    );
  });

  it('is refused when it is very long', () => {
    expect(problemOf([row('null', '', 'a'.repeat(MIB + 1))])).toMatchObject({
      field: 'name',
      message: 'Parameter 1: the name is too long.',
    });
  });

  it('keeps the values that were there when it was read', () => {
    const typed = { name: 'a', type: 'string' as ParamType, value: 'before' };
    const rows = [typed];
    const params = read(rows);
    typed.value = 'after';
    rows.push(typed);
    expect(params).toEqual(new Map([['a', 'before']]));
  });
});

describe('a name', () => {
  it.each(['', '1a', 'a b', 'a-b', '$a', 'é', 'a\n', ' a'])('%j is refused', (name) => {
    expect(problemOf([row('null', '', 'ok'), row('null', '', name)])).toMatchObject({
      row: 1,
      field: 'name',
    });
  });

  it('is refused the second time, on the second row', () => {
    const problem = problemOf([row('integer', '1'), row('null', '', 'b'), row('integer', '2')]);
    expect(problem).toEqual({
      row: 2,
      field: 'name',
      message: 'Parameter 3: an earlier parameter has this name.',
    });
  });
});

const NODE = `{"$grax":"node","v":{"db":"${'0'.repeat(32)}","id":"1","labels":[],"props":{}}}`;
const EDGE = `{"$grax":"edge","v":{"db":"${'0'.repeat(32)}","id":"1","type":"T","src":"1","dst":"2","props":{}}}`;
const PATH = `{"$grax":"path","v":{"db":"${'0'.repeat(32)}","nodes":["1"],"edges":[]}}`;
const MIB = 1 << 20;
const lists = (levels: number) => `${'['.repeat(levels)}${']'.repeat(levels)}`;

describe('a value', () => {
  it.each<[ParamType, string, RegExp]>([
    ['boolean', '', /true or false/],
    ['boolean', 'TRUE', /true or false/],
    ['integer', '', /integer is digits/],
    ['integer', '1.0', /integer is digits/],
    ['integer', '1e3', /integer is digits/],
    ['integer', '0x10', /integer is digits/],
    ['integer', ' 1', /integer is digits/],
    ['integer', '01', /integer is digits/],
    ['integer', '-0', /integer is digits/],
    ['integer', '9223372036854775808', /integer is digits/],
    ['integer', '-9223372036854775809', /integer is digits/],
    ['integer', '1'.repeat(100_000), /integer is digits/],
    ['float', '', /float is a number/],
    ['float', 'NaN', /float is a number/],
    ['float', 'Infinity', /float is a number/],
    ['float', '1.', /float is a number/],
    ['float', '.5', /float is a number/],
    ['float', '0x10', /float is a number/],
    ['float', '1e999', /too large or too small/],
    ['float', '1e-999', /too large or too small/],
    ['float', '-1e-999', /too large or too small/],
    ['float', '1'.repeat(MIB + 1), /over 1 MiB/],
    ['list', '[1e999]', /too large or too small/],
    ['map', '{"k":[-1e999]}', /too large or too small/],
    ['list', '[1e-999]', /too large or too small/],
    ['map', '{"k":1e-999}', /too large or too small/],
    ['list', '[[{"k":1e-999}]]', /too large or too small/],
    ['list', '[1e999,]', /not valid JSON/],
    ['list', '[9223372036854775808]', /from -9223372036854775808 to 9223372036854775807/],
    [
      'list',
      '[{"$grax":"int","v":"9223372036854775808"}]',
      /from -9223372036854775808 to 9223372036854775807/,
    ],
    ['bytes', '\ud800', /base64/],
    ['bytes', 'AP8', /base64/],
    ['bytes', 'AB==', /base64/],
    ['bytes', 'A"}', /base64/],
    ['list', '', /not valid JSON/],
    ['list', '[1,]', /not valid JSON/],
    ['list', '{}', /list is written/],
    ['map', '[]', /map is written/],
    ['map', 'null', /map is written/],
    ['map', '{"k":1,"k":2}', /twice/],
    ['map', '{"$grax":"x"}', /"\$grax"/],
    ['list', '[9007199254740993]', /2\^53/],
    ['list', '[-0.0]', /as the wire writes it/],
    ['list', '[{"$grax":"no","v":1}]', /tag is not known/],
    ['map', '{"a":{"$grax":"x"},"$graxy":1}', /begins "\$grax"/],
    ['list', NODE, /node, relationship or path/],
    ['map', EDGE, /node, relationship or path/],
    ['list', `[[${PATH}]]`, /node, relationship or path/],
    ['map', `{"k":${NODE}}`, /node, relationship or path/],
    ['list', lists(66), /nested too deeply/],
    ['list', lists(100_000), /nested too deeply/],
    ['string', 'x'.repeat(MIB - 1), /over 1 MiB/],
    ['string', 'é'.repeat(MIB / 2), /over 1 MiB/],
    ['bytes', 'A'.repeat(MIB), /over 1 MiB/],
    ['list', `["${'x'.repeat(MIB)}"]`, /over 1 MiB/],
    ['string', '\ud800', /cannot be sent/],
  ])('%s %.40j is refused, case %#', (type, value, why) => {
    const problem = problemOf([row('null', '', 'ok'), row(type, value)]);
    expect(problem).toMatchObject({ row: 1, field: 'value' });
    expect(problem.message).toMatch(why);
    expect(problem.message).toMatch(/^Parameter 2: /);
  });

  it.each<[ParamType, string]>([
    ['string', 'x'.repeat(MIB - 2)],
    ['list', lists(65)],
  ])('%s at the limit is taken, case %#', (type, value) => {
    expect(arrived([row(type, value)]).size).toBe(1);
  });

  it('of a type that is not one is not taken for another', () => {
    expect(() => readParams([row('date' as ParamType, '1')])).toThrow('unknown parameter type');
  });

  it('is not repeated in what is said of it', () => {
    for (const type of ['boolean', 'integer', 'float', 'bytes', 'list', 'map'] as const) {
      expect(problemOf([row(type, 'planted!')]).message).not.toContain('planted');
    }
    expect(problemOf([row('null', '', 'planted!')]).message).not.toContain('planted');
  });
});
