import { describe, expect, it } from 'vitest';
import { type Cell, decodeCell } from '../src/index.ts';

const int = (value: number | bigint) => ({ type: 'int', value }) as const;
const float = (text: string) => ({ type: 'float', text }) as const;
const bytes = (...value: number[]) => ({ type: 'bytes', value: new Uint8Array(value) }) as const;
const map = (...entries: [string, Cell][]) => ({ type: 'map', entries: new Map(entries) }) as const;
const tagged = (tag: string, payload: string) => `{"$grax":"${tag}","v":${payload}}`;
const quoted = (tag: string) => (payload: string) => tagged(tag, `"${payload}"`);

/** The kind of the refusal, or `accepted`. */
function outcome(text: string): string {
  try {
    decodeCell(text);
    return 'accepted';
  } catch (error) {
    return (error as { kind?: string }).kind ?? String(error);
  }
}

const MIN_I64 = '-9223372036854775808';
const MAX_I64 = '9223372036854775807';
const SAFE = 9007199254740991;

describe('accepted', () => {
  it.each<[string, Cell]>([
    ['null', null],
    ['true', true],
    ['false', false],
    ['0', int(0)],
    [`${SAFE}`, int(SAFE)],
    [`-${SAFE}`, int(-SAFE)],
    [quoted('int')(MIN_I64), int(BigInt(MIN_I64))],
    [quoted('int')('-9007199254740992'), int(-9007199254740992n)],
    [quoted('int')('9007199254740992'), int(9007199254740992n)],
    [quoted('int')(MAX_I64), int(BigInt(MAX_I64))],
    // Floats as the server writes them, then other spellings it reads.
    ...[
      ...['1.0', '0.0', '100.0', '0.00001', '1e+16', '1e-7', '1.5e-7', '5e-324'],
      ...['1.7976931348623157e+308', '-1.7976931348623157e+308'],
      ...['1e3', '1E3', '1e+05', '1.50', '1e-400', '0e400'],
      // Judged as correctly rounded, at both ends of the range.
      ...['1.7976931348623158e308', '-2.4703282292062328e-324'],
    ].map((text): [string, Cell] => [text, float(text)]),
    ...['nan', 'inf', '-inf', '-0'].map((text): [string, Cell] => [
      quoted('f64')(text),
      float(text),
    ]),
    ['""', ''],
    ['"$grax"', '$grax'],
    ['"9007199254740992"', '9007199254740992'],
    ['"\\u001f\\n\u00e9\u2028\ud83d\ude00"', '\u001f\n\u00e9\u2028\ud83d\ude00'],
    [quoted('bytes')(''), bytes()],
    [quoted('bytes')('AA=='), bytes(0)],
    [quoted('bytes')('AAE='), bytes(0, 1)],
    [quoted('bytes')('+/8A'), bytes(251, 255, 0)],
    ['[]', []],
    ['[1,[null]]', [int(1), [null]]],
    ['{}', map()],
    ['{"b":1,"a":2}', map(['b', int(1)], ['a', int(2)])],
    [
      '{"":1,"__proto__":2,"a$grax":3}',
      map(['', int(1)], ['__proto__', int(2)], ['a$grax', int(3)]),
    ],
    [tagged('map', '{"$grax":1,"v":2}'), map(['$grax', int(1)], ['v', int(2)])],
    [tagged('map', '{"$graxy":{},"plain":[]}'), map(['$graxy', map()], ['plain', []])],
    ['{"v":"nan","\\u0024grax":"f64"}', float('nan')],
    [' \t\r\n {"a" : [ 1 ] } \n', map(['a', [int(1)]])],
  ])('%j', (text, expected) => {
    expect(decodeCell(text)).toEqual(expected);
  });
});

const refused: Record<string, string[]> = {
  syntax: [
    '',
    'True',
    'nul',
    '1e400',
    '-1e400',
    '1.79769313486231581e308',
    '"\ud800"',
    '"\udc00"',
    '"\u0001"',
    '\ufeff1',
  ],
  'invalid-int': [
    ...[`${SAFE + 1}`, `-${SAFE + 1}`, '18446744073709551616', `1${'0'.repeat(400)}`],
    ...[
      ...['-9223372036854775809', '9223372036854775808', `${SAFE}`, `-${SAFE}`, '0', '-0', '1'],
      ...['+9007199254740992', '09007199254740992', '', '1e16', ' 9007199254740992'],
      ...['9007199254740992.0', '0x20000000000000', '9'.repeat(1000)],
    ].map(quoted('int')),
  ],
  'invalid-envelope': [
    ...['-0', '-0.0', '-0e0', '-1e-400', '-2.4703282292062327e-324'],
    ...['NaN', 'Infinity', '+inf', '0', '-0.0', '1.5', ''].map(quoted('f64')),
    ...['int', 'f64', 'bytes'].map((tag) => tagged(tag, '1')),
    ...['{"$grax":"f64"}', '{"$grax":"f64","w":"nan"}', '{"$grax":"f64","v":"nan","w":2}'],
    ...['{"$grax":1,"v":"x"}', '{"$grax":null,"v":"x"}', '{"$grax":["int"],"v":"x"}'],
    ...['[1]', '{}', '{"plain":1}'].map((payload) => tagged('map', payload)),
  ],
  'unknown-tag': [
    ...['', 'INT', 'constructor', '__proto__', 'mystery', 'node', 'edge', 'path'].map((tag) =>
      tagged(tag, '1'),
    ),
    // The tag wins over anything wrong with the payload.
    tagged('mystery', '{"a":1,"a":2}'),
    tagged('mystery', '1e400'),
  ],
  'invalid-base64': [
    ...['AQI', 'AQJ=', 'AB==', 'AQI==', '-_8=', 'AQI=\\n', '=', '====', 'A===', 'AA=A', 'A=AA'],
    ...['AAAAA', 'AA==AAAA', 'AA A'],
  ].map(quoted('bytes')),
  'map-escape-required': [
    ...['{"$grax-user":1}', '{"plain":1,"$graxy":2}', '[{"$grax-k":1}]'],
    tagged('map', '{"$grax-k":{"$grax-j":1}}'),
  ],
  'duplicate-key': [
    '{"a":1,"a":2}',
    '{"a":1,"\\u0061":2}',
    '{"$grax":"f64","v":"nan","v":"nan"}',
    '{"$grax":"f64","$grax":"f64","v":"nan"}',
    tagged('map', '{"$grax-k":1,"$grax-k":2}'),
    '[0,{"a":{"b":1,"b":1}}]',
  ],
};

describe('refused', () => {
  const cases = Object.entries(refused).flatMap(([kind, texts]) =>
    texts.map((text) => [kind, text] as const),
  );

  it.each(cases)('%s: %j', (kind, text) => {
    expect(outcome(text)).toBe(kind);
  });
});

describe('depth', () => {
  const shapes: [string, string, string][] = [
    ['lists', '[', ']'],
    ['maps', '{"a":', '}'],
    ['map escapes', '{"$grax":"map","v":{"$grax":', '}}'],
  ];
  const nest = (levels: number, leaf: string, open: string, close: string) =>
    open.repeat(levels) + leaf + close.repeat(levels);

  it.each(shapes)('takes a child at 64 and none at 65 in %s', (_, open, close) => {
    for (const leaf of ['1', '[]', '{}']) {
      expect(outcome(nest(64, leaf, open, close))).toBe('accepted');
      expect(outcome(nest(65, leaf, open, close))).toBe('nesting-too-deep');
    }
  });

  it('refuses before it visits the child', () => {
    expect(outcome(nest(65, '{"a":1,"a":2}', '[', ']'))).toBe('nesting-too-deep');
    expect(outcome(nest(10_000, '', '[', ']'))).toBe('nesting-too-deep');
  });
});

describe('size', () => {
  const LIMIT = 1 << 20;
  /** A string value of exactly `size` bytes, its quotes included, filled with `unit`. */
  const sized = (size: number, unit: string, width: number) => {
    const inner = size - 2;
    return `"${unit.repeat(Math.floor(inner / width))}${'x'.repeat(inner % width)}"`;
  };

  it.each([
    ['one-byte', 'x', 1],
    ['two-byte', '\u00e9', 2],
    ['three-byte', '\u20ac', 3],
    ['four-byte', '\ud83d\ude00', 4],
    ['escaped', '\\u0041', 6],
  ])('counts bytes of %s characters', (_, unit, width) => {
    expect(outcome(sized(LIMIT, unit, width))).toBe('accepted');
    expect(outcome(sized(LIMIT + 1, unit, width))).toBe('too-large');
  });

  it('leaves outer whitespace out and counts inner whitespace', () => {
    expect(outcome(` \n${sized(LIMIT, 'x', 1)}\t\r `)).toBe('accepted');
    expect(outcome(`[${' '.repeat(LIMIT - 3)}1]`)).toBe('accepted');
    expect(outcome(`[${' '.repeat(LIMIT - 2)}1]`)).toBe('too-large');
  });

  it('refuses every other kind of cell over it, before reading it', () => {
    expect(outcome(`[${'0,'.repeat(LIMIT / 2)}0]`)).toBe('too-large');
    expect(outcome(quoted('bytes')('A'.repeat(LIMIT)))).toBe('too-large');
    expect(outcome('x'.repeat(LIMIT + 1))).toBe('too-large');
  });
});
