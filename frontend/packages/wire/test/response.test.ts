import { describe, expect, it } from 'vitest';
import { decodeResponse } from '../src/index.ts';
import { type Change, OVER_U64, object, refuses, response, U64 } from './text.ts';

const COMMITTED = '{"kind":"committed"}';
const committed = (change: Change = {}) => response(COMMITTED, change);
const table = (change: Change = {}) =>
  response(
    object({
      kind: '"rows"',
      columns: '["a","b"]',
      rows: '[[1,2]]',
      stats: '{"rows_returned":1}',
      ...change,
    }),
  );
const shaped = (columns: string, rows: string, count: number, kind = 'rows') =>
  table({ kind: `"${kind}"`, columns, rows, stats: `{"rows_returned":${count}}` });
const ddl = (change: Change = {}) =>
  response(
    object({
      kind: '"ddl"',
      job_id: '0',
      index_id: '1',
      generation: '4294967295',
      state: '"online"',
      ...change,
    }),
  );
const deadline = (change: Change = {}) =>
  committed({
    effective_deadline: object({ timeout_ms: '0', clamped: 'false', ...change }),
  });

describe('version', () => {
  // Faults that would each be refused by a document of the supported version.
  const faulty = '"extra":1,"extra":2,"handle":7,"body":{"kind":"none","x":1e999}';

  it.each(['0', '1', '2', '4', '4294967295'])(
    'reports version %s before any other fault',
    (version) => {
      refuses(`{${faulty},"format_version":${version}}`, 'version-mismatch');
      refuses(`{"format\\u005fversion":${version},"body":null}`, 'version-mismatch');
    },
  );

  it('wants the version once, under its name however spelled', () => {
    expect(() => decodeResponse(`{"format\\u005fversion":3,"body":${COMMITTED}}`)).not.toThrow();
    refuses(committed({ format_version: undefined }), 'missing-member');
    refuses(`{"body":{"format_version":1}}`, 'missing-member');
    for (const second of ['"format_version":3', '"format\\u005fversion":1']) {
      refuses(`{"format_version":1,${second},"body":${COMMITTED}}`, 'duplicate-key');
    }
  });

  it('wants a u32 in an object', () => {
    for (const version of ['null', '-0', '3.0', '3e0', '"3"', '4294967296', '[3]']) {
      refuses(committed({ format_version: version }), 'invalid-member');
    }
    for (const text of ['[2]', 'null', '2']) refuses(text, 'invalid-member');
    refuses(`${committed()}x`, 'syntax');
  });
});

describe('response envelope', () => {
  it('takes a handle and a deadline that are null or absent', () => {
    const bare = { handle: null, effectiveDeadline: null, body: { kind: 'committed' } };
    expect(decodeResponse(committed())).toEqual(bare);
    expect(decodeResponse(committed({ handle: 'null', effective_deadline: 'null' }))).toEqual(bare);
  });

  it('refuses a member it does not list, a repeated one and a missing body', () => {
    refuses(committed({ extra: '1' }), 'unknown-member');
    refuses(`{"format_version":3,"__proto__":1,"body":${COMMITTED}}`, 'unknown-member');
    refuses(`{"format_version":3,"body":${COMMITTED},"bod\\u0079":1}`, 'duplicate-key');
    refuses('{"format_version":3}', 'missing-member');
  });

  it('holds a handle to 22 canonical characters', () => {
    const stem = `-_09${'z'.repeat(17)}`;
    for (const last of 'AQgw') {
      const handle = `${stem}${last}`;
      expect(decodeResponse(committed({ handle: `"${handle}"` }))).toMatchObject({ handle });
    }
    const bad = [
      stem,
      `${stem}AA`,
      `${stem}=`,
      `${stem}B`,
      `+${stem.slice(1)}A`,
      `/${stem.slice(1)}A`,
    ];
    for (const handle of bad) refuses(committed({ handle: `"${handle}"` }), 'invalid-member');
    refuses(committed({ handle: '1' }), 'invalid-member');
  });

  it('takes a deadline of exactly a u64 and a boolean', () => {
    expect(decodeResponse(deadline()).effectiveDeadline).toEqual({ timeoutMs: 0n, clamped: false });
    const top = deadline({ timeout_ms: U64, clamped: 'true' });
    expect(decodeResponse(top).effectiveDeadline).toEqual({
      timeoutMs: BigInt(U64),
      clamped: true,
    });
    for (const timeout_ms of [OVER_U64, '-1', '1.0', '"1"']) {
      refuses(deadline({ timeout_ms }), 'invalid-member');
    }
    refuses(deadline({ clamped: '0' }), 'invalid-member');
    refuses(deadline({ timeout_ms: undefined }), 'missing-member');
    refuses(deadline({ clamped: undefined }), 'missing-member');
    refuses(deadline({ extra: '1' }), 'unknown-member');
    refuses(committed({ effective_deadline: '[0,false]' }), 'invalid-member');
  });

  it('refuses a body of no known kind', () => {
    refuses(response('{}'), 'missing-member');
    refuses(response('[]'), 'invalid-member');
    for (const kind of ['1', '"clean"', '"Rows"', '"constructor"', '"__proto__"']) {
      refuses(response(`{"kind":${kind}}`), 'invalid-member');
    }
    refuses(response('{"kind":"committed","rows":[]}'), 'unknown-member');
  });
});

describe('a repeated member', () => {
  it.each([
    ['a rows body', table(), '"columns":["a","b"]'],
    ['a write body', table({ kind: '"write"' }), '"kind":"write"'],
    ['the stats', table(), '"rows_returned":1'],
    ['a ddl body', ddl(), '"job_id":0'],
    ['a committed body', committed(), '"kind":"committed"'],
    ['a deadline', deadline(), '"clamped":false'],
  ])('is refused in %s', (_, text, written) => {
    refuses(text.replace(written, `${written},${written}`), 'duplicate-key');
  });
});

describe('rows and write', () => {
  it.each(['rows', 'write'])('decodes a %s body', (kind) => {
    expect(decodeResponse(table({ kind: `"${kind}"` })).body).toMatchObject({
      kind,
      columns: ['a', 'b'],
      rows: [[{ value: 1 }, { value: 2 }]],
    });
  });

  it('wants exactly columns, rows of cells and the count', () => {
    for (const name of ['columns', 'rows', 'stats']) {
      refuses(table({ [name]: undefined }), 'missing-member');
    }
    refuses(table({ extra: '1' }), 'unknown-member');
    refuses(table({ columns: '["a",1]' }), 'invalid-member');
    refuses(table({ columns: '{}' }), 'invalid-member');
    refuses(table({ rows: '{}' }), 'invalid-member');
    refuses(table({ rows: '[1]' }), 'invalid-member');
    refuses(table({ stats: '[1]' }), 'invalid-member');
    refuses(table({ stats: '{}' }), 'missing-member');
    refuses(table({ stats: '{"rows_returned":1,"x":1}' }), 'unknown-member');
    refuses(table({ stats: '{"rows_returned":1.0}' }), 'invalid-member');
    refuses(table({ stats: `{"rows_returned":${OVER_U64}}` }), 'invalid-member');
  });

  it.each([
    ['1e999', 'syntax'],
    ['9007199254740992', 'invalid-int'],
    ['{"a":1,"a":2}', 'duplicate-key'],
    ['{"$grax":"none","v":1}', 'unknown-tag'],
    ['{"$grax":"path","v":{}}', 'invalid-entity'],
    ['{"$graxx":1}', 'map-escape-required'],
    [`${'['.repeat(65)}1${']'.repeat(65)}`, 'nesting-too-deep'],
  ] as const)('keeps the kind of a fault in a cell: %s', (cell, kind) => {
    refuses(table({ rows: `[[1,${cell}]]` }), kind);
  });

  it('accepts a table with no rows, and one with no columns', () => {
    expect(() => decodeResponse(shaped('[]', '[]', 0))).not.toThrow();
    expect(() => decodeResponse(shaped('["a"]', '[]', 0))).not.toThrow();
    expect(() => decodeResponse(shaped('[]', '[[],[]]', 2))).not.toThrow();
  });

  it.each([
    ['a cell more', '["a"]', '[[1,2]]', 1],
    ['a cell fewer', '["a"]', '[[]]', 1],
    ['a cell with no column', '[]', '[[1]]', 1],
    ['a later row of another width', '["a"]', '[[1],[]]', 2],
    ['a count one over', '["a"]', '[[1]]', 2],
    ['a count one under', '["a"]', '[[1]]', 0],
    ['a count with no rows', '[]', '[]', 1],
  ])('refuses %s', (_, columns, rows, count) => {
    for (const kind of ['rows', 'write']) {
      refuses(shaped(columns, rows, count, kind), 'row-shape');
    }
  });

  it.each(['rows', 'write'])('limits each cell of a %s body, and not the document', (kind) => {
    const cell = (bytes: number) => `"${'x'.repeat(bytes - 2)}"`;
    const two = (bytes: number) =>
      table({ kind: `"${kind}"`, rows: `[[ ${cell(1_048_576)} , ${cell(bytes)} ]]` });
    expect(() => decodeResponse(two(1_048_576))).not.toThrow();
    refuses(two(1_048_577), 'too-large');
  });
});

describe('ddl', () => {
  it.each(['building', 'online', 'failed', 'cancelled', 'dropping', 'removed'])(
    'takes the state %s',
    (state) => {
      expect(decodeResponse(ddl({ state: `"${state}"` })).body).toEqual({
        kind: 'ddl',
        jobId: 0,
        indexId: 1,
        generation: 4294967295,
        state,
      });
    },
  );

  it('wants exactly three u32 and a known state', () => {
    for (const name of ['job_id', 'index_id', 'generation']) {
      for (const bad of ['4294967296', '-1', '1.0', '"1"']) {
        refuses(ddl({ [name]: bad }), 'invalid-member');
      }
      refuses(ddl({ [name]: undefined }), 'missing-member');
    }
    for (const state of ['"Online"', '"none"', '{"building":null}']) {
      refuses(ddl({ state }), 'invalid-member');
    }
    refuses(ddl({ state: undefined }), 'missing-member');
    refuses(ddl({ extra: '1' }), 'unknown-member');
  });
});
