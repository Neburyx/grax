import { type Cell, decodeRequest, encodeRequest } from '@grax/wire';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { PARAM_TYPES, type ParamRow, type ParamType, readParams } from '../src/format/params.ts';
import * as store from '../src/state/params.ts';
import { Params, Value } from '../src/views/params.tsx';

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

describe('the rows that are held', () => {
  // The store is the module's own: what a case left is taken away.
  beforeEach(() => {
    for (const { id } of store.get()) store.remove(id);
  });

  /** Three integers, named `a`, `b` and `c`. */
  const three = () =>
    ['a', 'b', 'c'].map((name, at) => {
      const id = store.add();
      store.change(id, { name, value: `${at + 1}` });
      return id;
    });

  it('give no parameters where there are none', () => {
    expect(store.read()).toStrictEqual({});
  });

  it('send true for a boolean whose choice was not touched', () => {
    const id = store.add();
    store.change(id, { name: 'a' });
    store.change(id, { type: 'boolean' });
    expect(store.read().params).toEqual(new Map([['a', true]]));
  });

  it('give back what was typed after a row has been a boolean', () => {
    const id = store.add();
    store.change(id, { name: 'a', type: 'string', value: 'one\ntwo' });
    store.change(id, { type: 'boolean' });
    store.change(id, { value: 'false' });
    store.change(id, { name: 'b' });
    expect(store.read().params).toEqual(new Map([['b', false]]));
    store.change(id, { type: 'string' });
    expect(store.get()).toStrictEqual([{ id, name: 'b', type: 'string', value: 'one\ntwo' }]);
  });

  it('keep the others as they were when a middle one is changed or removed', () => {
    const [first, middle = 0, last] = three();
    const [one, , other] = store.get();
    store.change(middle, { name: 'd', value: '4' });
    expect(store.get()).toEqual([
      one,
      { id: middle, name: 'd', type: 'integer', value: '4' },
      other,
    ]);
    store.remove(middle);
    expect(store.get()).toEqual([one, other]);
    expect(store.get().map(({ id }) => id)).toEqual([first, last]);
  });

  it('are the same list until a change, which is told of once', () => {
    const told = vi.fn();
    const stop = store.subscribe(told);
    const id = store.add();
    const before = store.get();
    expect(store.get()).toBe(before);
    expect(told).toHaveBeenCalledTimes(1);
    store.change(id, { name: 'a' });
    expect([told.mock.calls.length, store.get() === before]).toEqual([2, false]);
    store.remove(id);
    expect(told).toHaveBeenCalledTimes(3);
    stop();
  });

  it('give what a later edit does not change', () => {
    const [id = 0] = three();
    const { params } = store.read();
    store.change(id, { name: 'd', value: '9' });
    store.add();
    expect(params).toEqual(
      new Map([
        ['a', int(1n)],
        ['b', int(2n)],
        ['c', int(3n)],
      ]),
    );
  });

  it('name the field at fault until its row is changed', () => {
    const [, middle = 0] = three();
    store.change(middle, { value: 'x' });
    expect(store.read().problem).toMatch(/^Parameter 2: /);
    expect(store.getFault()).toEqual({ id: middle, field: 'value' });
    store.change(middle, { value: '2' });
    expect(store.getFault()).toBeUndefined();
  });

  /** The last of three takes the first one's name, and is marked for it. */
  const duplicate = () => {
    const [first = 0, middle = 0, last = 0] = three();
    store.change(last, { name: 'a' });
    store.read();
    expect(store.getFault()).toEqual({ id: last, field: 'name' });
    return { first, middle, last };
  };

  it('take the mark off a name once another name is changed', () => {
    const { first } = duplicate();
    store.change(first, { name: 'z' });
    expect(store.getFault()).toBeUndefined();
  });

  it('take the mark off a name once a row is removed', () => {
    const { first } = duplicate();
    store.remove(first);
    expect(store.getFault()).toBeUndefined();
  });

  it('keep the mark of a name while another row changes its value or type', () => {
    const { first, last } = duplicate();
    store.change(first, { value: '9' });
    store.change(first, { type: 'string' });
    expect(store.getFault()).toEqual({ id: last, field: 'name' });
  });

  it('keep the mark of a value while another row is renamed or removed', () => {
    const [first = 0, middle = 0, last = 0] = three();
    store.change(middle, { value: 'x' });
    store.read();
    store.change(first, { name: 'z' });
    store.remove(last);
    expect(store.getFault()).toEqual({ id: middle, field: 'value' });
  });
});

describe('the button of the parameters', () => {
  it('is named by what it shows, with how many there are, once', () => {
    const drawn = () => renderToStaticMarkup(createElement(Params));
    for (const { id } of store.get()) store.remove(id);
    expect(drawn()).toContain('>Parameters</button>');
    store.add();
    store.add();
    expect(drawn()).toContain('>Parameters 2</button>');
    expect(drawn()).not.toMatch(/aria-label|aria-describedby|2 parameters/);
  });
});

describe('the field of a value', () => {
  const field = (type: ParamType, value: string) =>
    renderToStaticMarkup(
      createElement(Value, { row: { id: 1, name: 'a', type, value }, at: 1, invalid: false }),
    );
  const lines = (markup: string) => /<textarea[^>]* rows="(\d+)"/.exec(markup)?.[1];

  it.each<ParamType>(['string', 'list', 'map'])(
    'is of lines for a %s, and says of a CR',
    (type) => {
      const drawn = field(type, 'x');
      // One line until the value has a second.
      expect(lines(drawn)).toBe('1');
      expect(lines(field(type, 'x\ny'))).toBe('2');
      expect(drawn).toContain('aria-describedby="params-said-1"');
      expect(drawn).toContain('CR');
    },
  );

  it.each<ParamType>(['integer', 'float', 'bytes'])('is of one line for a %s', (type) => {
    expect(field(type, '1')).toContain('<input type="text"');
  });

  it.each<ParamType>(['integer', 'float', 'bytes'])(
    'shows every line that a %s was left with',
    (type) => {
      const drawn = field(type, '1\n2\n3');
      expect(lines(drawn)).toBe('3');
      expect(drawn).toContain('1\n2\n3</textarea>');
      expect(drawn).not.toContain('<input');
    },
  );

  it('shows no more than six lines at once', () => {
    expect(lines(field('string', 'x\n'.repeat(20)))).toBe('6');
  });
});
