import { describe, expect, it } from 'vitest';
import {
  decodeCancelRequest,
  decodeCapabilities,
  decodeErrorResponse,
  decodeHealth,
  decodeIndexDdlRequest,
  decodeIndexJob,
  decodeIndexList,
  decodeReadiness,
  decodeRecord,
  decodeResponse,
  decodeSchema,
  decodeTerminal,
  WireError,
  type WireErrorKind,
} from '../src/index.ts';
import {
  type Change,
  clean,
  FLAT,
  failed,
  HEALTH,
  header,
  JOB,
  OVER_U64,
  object,
  READINESS,
  row,
  SCHEMA,
  stopped,
  terminal,
  U64,
} from './text.ts';

const envelope = (body: string, change: Change = {}) =>
  object({ format_version: '3', body, ...change });
const refuses = (line: string, kind: WireErrorKind) =>
  expect(() => decodeRecord(line)).toThrow(new WireError(kind));
/** A body is judged the same in a record and in an envelope of its own. */
const refusesBody = (body: string, kind: WireErrorKind) => {
  refuses(terminal(body), kind);
  expect(() => decodeTerminal(envelope(body))).toThrow(new WireError(kind));
};

describe('record', () => {
  it('is one object of a known kind', () => {
    for (const line of ['', ' ', `${row()}${row()}`, `${row()},`]) refuses(line, 'syntax');
    refuses('[]', 'invalid-member');
    refuses('{"values":[]}', 'missing-member');
    for (const kind of ['1', '"Row"', '"constructor"']) {
      refuses(`{"kind":${kind}}`, 'invalid-member');
    }
    refuses('{"kind":"row","kind":"row","values":[]}', 'duplicate-key');
    expect(() => decodeRecord(`${row()}\r`)).not.toThrow();
  });

  it.each([
    ['header', (change: Change) => object({ kind: '"header"', columns: '[]', ...change })],
    ['terminal', (change: Change) => object({ kind: '"terminal"', body: clean(), ...change })],
  ])('holds the version of a %s', (_, record) => {
    expect(() => decodeRecord(record({ format_version: '3' }))).not.toThrow();
    for (const format_version of ['1', '2', '4']) {
      refuses(record({ format_version, extra: '1' }), 'version-mismatch');
    }
    refuses(record({}), 'missing-member');
    refuses(record({ format_version: '3.0' }), 'invalid-member');
  });

  it('has exactly the members of a header', () => {
    expect(decodeRecord(header('[]'))).toEqual({ kind: 'header', columns: [] });
    refuses(header('[1]'), 'invalid-member');
    refuses(header('{}'), 'invalid-member');
    refuses('{"kind":"header","format_version":3}', 'missing-member');
    refuses(header().replace('}', ',"values":[]}'), 'unknown-member');
  });

  it('has exactly the members of a row, each cell under its own limit', () => {
    refuses('{"kind":"row"}', 'missing-member');
    refuses(row('{}'), 'invalid-member');
    refuses('{"kind":"row","values":[],"format_version":3}', 'unknown-member');
    refuses(row('[9007199254740992]'), 'invalid-int');
    const cell = `"${'x'.repeat(1_048_574)}"`;
    expect(() => decodeRecord(row(`[${cell},${cell}]`))).not.toThrow();
    refuses(row(`[1,"x${cell.slice(1)}]`), 'too-large');
  });
});

describe('version before structure', () => {
  const body = clean();
  it.each([
    ['a header record', decodeRecord, { kind: '"header"', columns: '[]' }, 'columns'],
    ['a terminal record', decodeRecord, { kind: '"terminal"', body }, 'body'],
    ['a terminal envelope', decodeTerminal, { body }, 'body'],
    ['a response', decodeResponse, { body: '{"kind":"committed"}' }, 'body'],
    ['a flat error', decodeErrorResponse, FLAT, 'code'],
    ['health', decodeHealth, HEALTH, 'state'],
    ['readiness', decodeReadiness, READINESS, 'readiness'],
    ['an advertisement', decodeCapabilities, { entries: '[]' }, 'entries'],
    ['a cancel request', decodeCancelRequest, { handle: `"${'A'.repeat(22)}"` }, 'handle'],
    ['an index job', decodeIndexJob, JOB, 'label'],
    ['an index list', decodeIndexList, { indexes: '[]' }, 'indexes'],
    ['a schema', decodeSchema, SCHEMA, 'labels'],
    ['an index request', decodeIndexDdlRequest, { label: '"l"', property: '"p"' }, 'label'],
  ] as const)('holds in %s', (_, decode, members: Change, needed) => {
    const faults = (version: string): [string, WireErrorKind][] => {
      const written = (change: Change) =>
        object({ format_version: version, ...members, ...change });
      const twice = written({}).replace(`"${needed}":`, `"${needed}":1,"${needed}":`);
      return [
        [twice, 'duplicate-key'],
        [written({ x: '0' }), 'unknown-member'],
        [written({ [needed]: undefined }), 'missing-member'],
        [written({ [needed]: '1' }), 'invalid-member'],
      ];
    };
    for (const [text, kind] of faults('3')) expect(() => decode(text)).toThrow(new WireError(kind));
    for (const [text] of faults('1')) {
      expect(() => decode(text)).toThrow(new WireError('version-mismatch'));
    }
  });

  it('finds the kind and the version however their names are spelled', () => {
    const named = (version: number, rest: string) =>
      `{"kin\\u0064":"header","format\\u005fversion":${version},"columns":[]${rest}}`;
    expect(decodeRecord(named(3, ''))).toEqual({ kind: 'header', columns: [] });
    refuses(named(1, ',"x":0,"x":0'), 'version-mismatch');
  });

  it('cannot judge a record whose kind is not one string', () => {
    for (const second of ['"kind":"header"', '"kin\\u0064":"row"']) {
      refuses(`{"kind":"header",${second},"format_version":1}`, 'duplicate-key');
      refuses(`{"kind":"terminal",${second},"format_version":1}`, 'duplicate-key');
    }
    refuses('{"format_version":1}', 'missing-member');
    refuses('{"kind":1,"format_version":1}', 'invalid-member');
  });
});

describe('terminal envelope', () => {
  it('takes a handle and a deadline, null or absent', () => {
    const bare = { handle: null, effectiveDeadline: null, body: { kind: 'clean' } };
    expect(decodeTerminal(envelope(clean()))).toMatchObject(bare);
    const nulls = envelope(clean(), { handle: 'null', effective_deadline: 'null' });
    expect(decodeTerminal(nulls)).toMatchObject(bare);
    const full = envelope(clean(), {
      handle: '"AAAAAAAAAAAAAAAAAAAAAA"',
      effective_deadline: '{"timeout_ms":1,"clamped":true}',
    });
    expect(decodeTerminal(full)).toMatchObject({
      handle: 'AAAAAAAAAAAAAAAAAAAAAA',
      effectiveDeadline: { timeoutMs: 1n, clamped: true },
    });
  });

  it('has exactly its members, and its version first', () => {
    const wants = (text: string, kind: WireErrorKind) =>
      expect(() => decodeTerminal(text)).toThrow(new WireError(kind));
    wants(envelope(clean(), { kind: '"terminal"' }), 'unknown-member');
    wants(envelope(clean(), { extra: '1' }), 'unknown-member');
    wants('{"format_version":3}', 'missing-member');
    wants(object({ body: clean() }), 'missing-member');
    for (const format_version of ['1', '2', '4']) {
      wants(envelope('1', { format_version, extra: '1' }), 'version-mismatch');
    }
    wants(envelope(clean(), { format_version: '3.0' }), 'invalid-member');
    wants(envelope('[]'), 'invalid-member');
    refuses(terminal(clean(), { extra: '1' }), 'unknown-member');
    refuses(terminal(clean(), { handle: '"A"' }), 'invalid-member');
  });

  it('has a body of one of three kinds, each with its own members', () => {
    refusesBody('{}', 'missing-member');
    refusesBody('{"kind":"rows"}', 'invalid-member');
    refusesBody('{"kind":"clean"}', 'missing-member');
    refusesBody('{"kind":"reason","reason":"deadline"}', 'missing-member');
    refusesBody('{"kind":"reason","stats":{"rows_returned":0}}', 'missing-member');
    refusesBody(failed({ code: undefined }), 'missing-member');
    refusesBody(failed({ message: undefined }), 'missing-member');
    refusesBody(failed({ stats: '{"rows_returned":0}' }), 'unknown-member');
    refusesBody(clean().replace('}}', '},"code":"BUSY"}'), 'unknown-member');
    refusesBody(stopped('deadline').replace('}}', '},"message":""}'), 'unknown-member');
  });

  it('declares its rows as exactly one u64', () => {
    const counted = (count: string) => decodeTerminal(envelope(clean(count))).body;
    expect(counted(U64)).toEqual({ kind: 'clean', rowsReturned: BigInt(U64) });
    for (const count of [OVER_U64, '-1', '1.0', '"1"']) refusesBody(clean(count), 'invalid-member');
    refusesBody('{"kind":"clean","stats":{}}', 'missing-member');
    refusesBody('{"kind":"clean","stats":{"rows_returned":0,"x":0}}', 'unknown-member');
    refusesBody('{"kind":"clean","stats":[0]}', 'invalid-member');
  });

  it('takes only listed codes and reasons, written as strings', () => {
    for (const code of ['"internal_error"', '"NEW_CODE"', '"__proto__"', '{"BUSY":null}']) {
      refusesBody(failed({ code }), 'invalid-member');
    }
    for (const reason of ['Deadline', 'timeout', 'constructor']) {
      refusesBody(stopped(reason), 'invalid-member');
    }
    refusesBody(stopped('deadline').replace('"deadline"', '{"deadline":null}'), 'invalid-member');
  });

  it('takes no other message than the one of the code', () => {
    for (const message of ['"An internal error occurred"', '""', '"/var/db: corrupt"']) {
      refusesBody(failed({ message }), 'non-canonical-message');
    }
    refusesBody(failed({ code: '"BUSY"' }), 'non-canonical-message');
    refusesBody(failed({ message: '1' }), 'invalid-member');
  });
});
