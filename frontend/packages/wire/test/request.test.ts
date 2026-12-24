import { describe, expect, it } from 'vitest';
import {
  type Cell,
  decodeParams,
  decodeRequest,
  encodeCell,
  encodeIndexDdlRequest,
  encodeRequest,
  encodeRequestedDeadline,
  type StatementRequest,
  WireError,
  type WireErrorKind,
} from '../src/index.ts';

const good: StatementRequest = {
  queryHandle: 'ABEiM0RVZneImaq7zN3u_w',
  statement: 'RETURN 1 AS n',
  mode: 'read',
};

describe('request', () => {
  it.each(['read', 'write', 'auto'] as const)('is spelled as the canonical one (%s)', (mode) => {
    expect(encodeRequest({ ...good, mode })).toBe(
      `{"query_handle":"ABEiM0RVZneImaq7zN3u_w","requested_deadline":null,"statement":"RETURN 1 AS n","params":{},"mode":"${mode}","framing":"ndjson","format_version":3}`,
    );
  });

  it.each<[string, Partial<StatementRequest>]>([
    ['a short handle', { queryHandle: 'ABEiM0RVZneImaq7zN3u_' }],
    ['a handle that is not canonical', { queryHandle: 'ABEiM0RVZneImaq7zN3u_x' }],
    ['a handle in an array', { queryHandle: ['ABEiM0RVZneImaq7zN3u_w'] as never }],
    ['another mode', { mode: 'all' as 'read' }],
    ['half a surrogate pair', { statement: "RETURN '\ud800'" }],
    ['a body over the cap', { statement: 'é'.repeat(2 * 1024 * 1024) }],
  ])('refuses %s, saying nothing of the statement', (_, change) => {
    expect(() => encodeRequest({ ...good, ...change })).toThrow(/^wire: [a-z-]+$/);
  });

  it('takes a whole surrogate pair', () => {
    expect(encodeRequest({ ...good, statement: "RETURN '😀'" })).toContain('😀');
  });
});

const MIB = 1 << 20;
const int = (value: number | bigint): Cell => ({ type: 'int', value });
const float = (text: string): Cell => ({ type: 'float', text });
const map = (...entries: [string, Cell][]): Cell => ({ type: 'map', entries: new Map(entries) });
const nest = (depth: number): Cell => (depth === 0 ? null : [nest(depth - 1)]);
const withParam = (value: unknown) =>
  encodeRequest({ ...good, params: new Map([['p', value as Cell]]) });

describe('a parameter', () => {
  it.each<[Cell, string]>([
    [int(-9007199254740991), '-9007199254740991'],
    [int(9007199254740992n), '{"$grax":"int","v":"9007199254740992"}'],
    [int(-(1n << 63n)), '{"$grax":"int","v":"-9223372036854775808"}'],
    [int((1n << 63n) - 1n), '{"$grax":"int","v":"9223372036854775807"}'],
    [float('1.0'), '1.0'],
    [float('1e300'), '1e300'],
    [float('-0'), '{"$grax":"f64","v":"-0"}'],
    [float('-inf'), '{"$grax":"f64","v":"-inf"}'],
    [{ type: 'bytes', value: new Uint8Array([255, 0]) }, '{"$grax":"bytes","v":"/wA="}'],
    // By code point: the unit of the first name is the greater of the two.
    [map(['\u{10000}', true], ['\uffff', null]), '{"\uffff":null,"\u{10000}":true}'],
    [map(['$grax', [map()]]), '{"$grax":"map","v":{"$grax":[{}]}}'],
  ])('is spelled one way (%#)', (value, spelled) => {
    expect(encodeCell(value)).toBe(spelled);
  });

  const node = { type: 'node', db: '0'.repeat(32), id: '1', labels: [], props: new Map() };
  it.each<[string, unknown, string]>([
    ['an entity', node, 'invalid-entity'],
    ['an entity inside', [map(['e', { type: 'path' } as never])], 'invalid-entity'],
    ['an integer beyond i64', int(1n << 63n), 'invalid-int'],
    ['an integer below i64', int(-(1n << 63n) - 1n), 'invalid-int'],
    ['an unsafe number', int(2 ** 53), 'invalid-int'],
    ['a negative zero integer', int(-0), 'invalid-int'],
    ['a float spelled as an integer', float('1'), 'invalid-member'],
    ['a native negative zero', float('-0.0'), 'invalid-member'],
    ['a float past all numbers', float('1e999'), 'invalid-member'],
    ['another float word', float('NaN'), 'invalid-member'],
    ['a plain number', 1, 'invalid-member'],
    ['nothing', undefined, 'invalid-member'],
    ['a hole', new Array(1), 'invalid-member'],
    ['a plain object', { a: 1 }, 'invalid-member'],
    ['a name that is no string', { type: 'map', entries: new Map([[1, null]]) }, 'invalid-member'],
    ['half a surrogate', '\ud800', 'invalid-member'],
    ['half a surrogate in a name', map(['\udc00', null]), 'invalid-member'],
    ['a value one byte too long', 'x'.repeat(MIB - 1), 'too-large'],
    ['bytes too long', { type: 'bytes', value: new Uint8Array(MIB) }, 'too-large'],
    ['a list one level too deep', nest(65), 'nesting-too-deep'],
  ])('is refused when it is %s, saying only why', (_, value, kind) => {
    expect(() => withParam(value)).toThrow(new WireError(kind as WireErrorKind));
  });

  it('is taken at each bound', () => {
    expect(encodeCell('x'.repeat(MIB - 2))).toHaveLength(MIB);
    expect(encodeCell(nest(64))).toContain('null');
    // Four values of a mebibyte or less, filling the body to its last byte.
    const filled = (last: number) =>
      encodeRequest({
        ...good,
        params: new Map([...'abcd'].map((name, at) => [name, 'x'.repeat(at < 3 ? MIB - 2 : last)])),
      });
    const room = 4 * MIB - filled(0).length;
    expect(filled(room)).toHaveLength(4 * MIB);
    expect(() => filled(room + 1)).toThrow(new WireError('too-large'));
  });

  it('takes a map of parameters only, and a deadline the server takes', () => {
    expect(() => encodeRequest({ ...good, params: {} as never })).toThrow('invalid-member');
    expect(encodeRequestedDeadline({ timeoutMs: (1n << 64n) - 1n })).toBe(
      '{"timeout_ms":18446744073709551615}',
    );
    for (const requestedDeadline of [null, undefined]) {
      expect(encodeRequest({ ...good, requestedDeadline })).toContain('"requested_deadline":null');
    }
    for (const requestedDeadline of [false, 0, '']) {
      expect(() =>
        encodeRequest({ ...good, requestedDeadline: requestedDeadline as never }),
      ).toThrow(new WireError('invalid-member'));
    }
    for (const timeoutMs of [0n, 1n << 64n, 5 as never]) {
      expect(() => encodeRequest({ ...good, requestedDeadline: { timeoutMs } })).toThrow(
        'invalid-member',
      );
    }
    expect(() => encodeIndexDdlRequest({ label: 'a b', property: 'p' })).toThrow('invalid-member');
  });
});

const tooLarge = new WireError('too-large');
const refused = new WireError('invalid-member');

describe('parameters written by themselves', () => {
  const one = (value: string) => `{"p":${value}}`;
  const string = (bytes: number) => `"${'x'.repeat(bytes - 2)}"`;
  const lists = (depth: number) => `${'['.repeat(depth)}null${']'.repeat(depth)}`;
  const padded = (bytes: number) => `{}${' '.repeat(bytes - 2)}`;

  it('are each under the limits of a cell', () => {
    expect(decodeParams(one(string(MIB))).get('p')).toHaveLength(MIB - 2);
    expect(() => decodeParams(one(string(MIB + 1)))).toThrow(tooLarge);
    expect(decodeParams(one(lists(64))).has('p')).toBe(true);
    expect(() => decodeParams(one(lists(65)))).toThrow(new WireError('nesting-too-deep'));
  });

  it('are together under the limit of a body, counted in bytes', () => {
    expect(decodeParams(padded(4 * MIB))).toEqual(new Map());
    expect(() => decodeParams(padded(4 * MIB + 1))).toThrow(tooLarge);
    expect(() => decodeParams(`{"${'é'.repeat(2 * MIB)}":1}`)).toThrow(tooLarge);
  });
});

/** A map as a caller's own class, which says other things of itself than a `Map` holds. */
class Twice extends Map<string, Cell> {
  override *keys(): MapIterator<string> {
    yield* ['a', 'a'];
  }
  override *entries(): MapIterator<[string, Cell]> {
    yield* [['a', 1] as never, ['a', 2] as never];
  }
  override [Symbol.iterator](): MapIterator<[string, Cell]> {
    return this.entries();
  }
}
const thrower = (name: string) =>
  Object.defineProperty({}, name, {
    get: () => {
      throw new Error('secret');
    },
  });

describe("a caller's object", () => {
  it('has the entries of its map taken by the iteration of Map itself', () => {
    const params = new Twice([['a', null]]);
    expect(encodeRequest({ ...good, params })).toContain('"params":{"a":null}');
    expect(encodeCell({ type: 'map', entries: params })).toBe('{"a":null}');
  });

  it('is measured before a map of it is ordered', () => {
    // The second name is no name; it is not come to.
    const past = (limit: number) =>
      new Map<string, Cell>([
        ['x'.repeat(limit - 5), null],
        [1 as never, null],
      ]);
    expect(() => encodeCell({ type: 'map', entries: past(MIB) })).toThrow(tooLarge);
    expect(() => encodeRequest({ ...good, params: past(4 * MIB) })).toThrow(tooLarge);
    const exact = (name: number) => map(['x'.repeat(name), int(0)]);
    expect(encodeCell(exact(MIB - 6))).toHaveLength(MIB);
    expect(() => encodeCell(exact(MIB - 5))).toThrow(tooLarge);
  });

  it.each<[string, () => unknown]>([
    ['a cell', () => withParam(thrower('type'))],
    ['a request', () => encodeRequest(thrower('statement') as never)],
    ['a deadline', () => encodeRequestedDeadline(thrower('timeoutMs') as never)],
    ['an index', () => encodeIndexDdlRequest(thrower('label') as never)],
    ['a bare cell', () => encodeCell(thrower('type') as never)],
  ])('says only the kind of what %s throws', (_, encode) => {
    expect(encode).toThrow(refused);
  });

  it('holds in a list only what the list owns', () => {
    const list = new Array(1);
    Object.setPrototypeOf(list, Object.assign([], [true]));
    expect(() => withParam(list)).toThrow(refused);
  });

  const bytes = (value: unknown) => encodeCell({ type: 'bytes', value: value as Uint8Array });

  it.each<[string, unknown]>([
    ['length', 0],
    ['byteLength', 0],
    ['byteOffset', 0],
    ['buffer', new ArrayBuffer(3)],
  ])('has its bytes taken whatever it says its %s is', (name, said) => {
    const value = Uint8Array.of(0, 255, 0).subarray(1);
    Object.defineProperty(value, name, { value: said });
    expect(bytes(value)).toBe('{"$grax":"bytes","v":"/wA="}');
  });

  it('has bytes only from what is an array of bytes, with its buffer still there', () => {
    const wide = Object.setPrototypeOf(Uint16Array.of(1), Uint8Array.prototype);
    const buffer = new (ArrayBuffer as new (n: number, o: object) => ArrayBuffer)(2, {
      maxByteLength: 2,
    });
    const shrunk = new Uint8Array(buffer, 0, 2);
    (buffer as unknown as { resize: (n: number) => void }).resize(1);
    for (const value of [wide, shrunk, new Int8Array(1), Object.create(Uint8Array.prototype)]) {
      expect(() => bytes(value)).toThrow(refused);
    }
  });

  const forged = (more: object) => Object.assign(new WireError('invalid-member'), more);
  const unreadable = () => {
    throw new Error('secret');
  };
  it.each<[string, unknown, WireErrorKind]>([
    ['a text of its own', forged({ message: 'secret' }), 'invalid-member'],
    ['a cause', forged({ cause: 'secret' }), 'invalid-member'],
    ['an unknown kind', forged({ kind: 'secret' }), 'invalid-member'],
    ['a known kind', forged({ kind: 'too-large', message: 'secret' }), 'too-large'],
    [
      'a kind that throws',
      Object.defineProperty({}, 'kind', { get: unreadable }),
      'invalid-member',
    ],
    ['a proxy', new Proxy({}, { get: unreadable, getPrototypeOf: unreadable }), 'invalid-member'],
    ['nothing', null, 'invalid-member'],
  ])('passes on only a kind of an error it throws with %s', (_, own, kind) => {
    const cell = Object.defineProperty({}, 'type', {
      get: () => {
        throw own;
      },
    });
    let thrown: unknown;
    try {
      encodeCell(cell as never);
    } catch (error) {
      thrown = error;
    }
    expect(thrown === own).toBe(false);
    expect(thrown).toBeInstanceOf(WireError);
    const { message, cause } = thrown as WireError;
    expect([message, cause, (thrown as WireError).kind]).toEqual([
      `wire: ${kind}`,
      undefined,
      kind,
    ]);
  });
});

describe('an index', () => {
  const index = (label: string) => encodeIndexDdlRequest({ label, property: 'p' });

  it('is under the limit of a body, and is measured before it is looked through', () => {
    const room = 4 * MIB - index('a').length + 1;
    expect(index('a'.repeat(room))).toHaveLength(4 * MIB);
    expect(() => index('a'.repeat(room + 1))).toThrow(tooLarge);
    expect(() => index(' '.repeat(4 * MIB + 1))).toThrow(tooLarge);
  });
});

describe('a request that is read', () => {
  const read = (change: string, to: string) => () =>
    decodeRequest(encodeRequest(good).replace(change, to));

  it.each<[string, string, string]>([
    ['"format_version":3', '"format_version":2', 'version-mismatch'],
    ['"format_version":3', '"format_version":4', 'version-mismatch'],
    [
      '"params":{}',
      '"params":{"p":{"$grax":"path","v":{"db":"00000000000000000000000000000000","nodes":["1"],"edges":[]}}}',
      'invalid-entity',
    ],
    ['"mode":"read"', '"mode":"all"', 'invalid-member'],
    ['"mode":"read"', '"mode":"read","more":1', 'unknown-member'],
  ])('is refused with %s as %s', (change, to, kind) => {
    expect(read(change, to)).toThrow(new WireError(kind as WireErrorKind));
  });
});
