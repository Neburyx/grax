import { ERROR_CODES, type ErrorCode, TERMINAL_REASONS, type TerminalReason } from '@grax/wire';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { classify } from '../src/outcome.ts';
import type { RunEnd } from '../src/protocol.ts';
import { closeClients } from './clients.ts';
import { type Answer, ack, answers, connected } from './harness.ts';

afterEach(closeClients);

// Everything expected is written out here and not read from the table.
const FAILED: ErrorCode[] = [
  'SYNTAX_ERROR',
  'UNSUPPORTED_STATEMENT',
  'UNSUPPORTED_VERSION',
  'UNDEFINED_VARIABLE',
  'UNKNOWN_FUNCTION',
  'INVALID_QUERY',
  'UNKNOWN_PARAMETER',
  'TYPE_ERROR',
  'DDL_REQUIRES_AUTO_COMMIT',
  'REQUEST_TOO_LARGE',
  'WRITE_TOO_LARGE',
  'STORAGE_UNAVAILABLE',
  'NOT_PERMITTED',
  'ARITHMETIC_OVERFLOW',
  'NODE_NOT_FOUND',
  'EDGE_NOT_FOUND',
  'MISSING_ENDPOINT',
  'NODE_HAS_EDGES',
  'INDEX_ENCODING_ERROR',
  'INDEX_ALREADY_EXISTS',
  'INDEX_NOT_FOUND',
];
const UNKNOWN: ErrorCode[] = [
  'INVALID_ARGUMENT',
  'OUTCOME_UNKNOWN',
  'BUSY',
  'IO_ERROR',
  'CORRUPTION',
  'INTERNAL_ERROR',
  'CODEC_ERROR',
  'RESOURCE_LIMIT',
  'CAPACITY_ERROR',
  'RESPONSE_BUFFER_OVERFLOW',
  'DATABASE_BUSY',
  'SCHEDULER_ALREADY_RUNNING',
  'SCHEDULER_PANICKED',
  'SCHEDULER_STOPPED',
  'ALREADY_SERVING',
  'INVALID_CONFIGURATION',
  'UNSUPPORTED_FILE',
  'MIGRATION_REQUIRED',
  'INDEX_JOB_NOT_FOUND',
];
/** Read mode, then every other mode. */
const CODES: [ErrorCode, string, string][] = [
  ...FAILED.map((code): [ErrorCode, string, string] => [code, 'failed', 'failed']),
  ['CANCELLED', 'stopped', 'stopped'],
  ['DEADLINE_EXCEEDED', 'deadline', 'deadline'],
  ...UNKNOWN.map((code): [ErrorCode, string, string] => [code, 'failed', 'unknown']),
];
const REASONS: [TerminalReason, string, string][] = [
  ['deadline', 'deadline', 'deadline'],
  ['cancelled', 'stopped', 'stopped'],
  ['administrative_termination', 'stopped', 'stopped'],
  ['disconnect', 'failed', 'unknown'],
  ['commit_critical', 'failed', 'unknown'],
];
const TEXT = 'the statement was refused or may already have run';
const MODES = ['read', 'write', 'auto'] as const;

type Body = { kind: 'error'; code: ErrorCode } | { kind: 'reason'; reason: TerminalReason };
const lone = (body: Body) => ({ kind: 'terminal', end: { body } }) as unknown as RunEnd;
const headed = (body: Body) => ({ kind: 'stream', end: { body } }) as unknown as RunEnd;
const refused = (code: ErrorCode) => ({ kind: 'refused', error: { code } }) as unknown as RunEnd;
/** The whole verdict in each mode, so that words where none belong are seen. */
const verdicts = (end: RunEnd) => MODES.map((mode) => classify(mode, end));
/** Read mode's state, then that of the two other modes, with their words if they have any. */
const told = (read: string, other: string, text?: string) => {
  const rest = { state: other, ...(text && { text }) };
  return [{ state: read }, rest, rest];
};

describe('the outcome table', () => {
  it('is expected to name every code and reason of the wire, each once', () => {
    expect(CODES.map(([code]) => code).sort()).toEqual([...ERROR_CODES].sort());
    expect(REASONS.map(([reason]) => reason).sort()).toEqual([...TERMINAL_REASONS].sort());
    expect([FAILED.length, UNKNOWN.length, CODES.length, REASONS.length]).toEqual([21, 19, 42, 5]);
  });

  it.each(CODES)('has %s as %s when reading, else %s', (code, read, other) => {
    const body: Body = { kind: 'error', code };
    const text = code === 'INVALID_ARGUMENT' ? TEXT : undefined;
    for (const end of [lone(body), refused(code)]) {
      expect(verdicts(end)).toStrictEqual(told(read, other, text));
    }
    // After a header the statement is a read, in whatever mode it was sent.
    expect(verdicts(headed(body))).toStrictEqual(told(read, read));
  });

  it.each(REASONS)('has the reason %s as %s when reading, else %s', (reason, read, other) => {
    const body: Body = { kind: 'reason', reason };
    expect(verdicts(lone(body))).toStrictEqual(told(read, other));
    expect(verdicts(headed(body))).toStrictEqual(told(read, read));
  });

  // These are definite outside read mode only because a write that fails partway is rolled back
  // whole. Were it not, a shared transaction could commit part of a write reported as not run,
  // and all seven would have to be `unknown`.
  it('rests seven rows on a failed write being rolled back', () => {
    const codes = ['CANCELLED', 'DEADLINE_EXCEEDED', 'EDGE_NOT_FOUND', 'NODE_HAS_EDGES'] as const;
    const reasons = ['cancelled', 'administrative_termination', 'deadline'] as const;
    const rows = [
      ...codes.map((code) => [code, classify('write', lone({ kind: 'error', code }))]),
      ...reasons.map((reason) => [reason, classify('write', lone({ kind: 'reason', reason }))]),
    ];
    expect(rows).toStrictEqual([
      ['CANCELLED', { state: 'stopped' }],
      ['DEADLINE_EXCEEDED', { state: 'deadline' }],
      ['EDGE_NOT_FOUND', { state: 'failed' }],
      ['NODE_HAS_EDGES', { state: 'failed' }],
      ['cancelled', { state: 'stopped' }],
      ['administrative_termination', { state: 'stopped' }],
      ['deadline', { state: 'deadline' }],
    ]);
  });

  it('has a request refused as not permitted as failed, not unknown, in every mode', () => {
    for (const mode of MODES) {
      expect(classify(mode, refused('NOT_PERMITTED'))).toStrictEqual({ state: 'failed' });
    }
  });

  it('has a change whose outcome is unknown as unknown, however it arrives outside read mode', () => {
    const body: Body = { kind: 'error', code: 'OUTCOME_UNKNOWN' };
    for (const mode of ['write', 'auto'] as const) {
      for (const end of [refused('OUTCOME_UNKNOWN'), lone(body)]) {
        expect(classify(mode, end)).toStrictEqual({ state: 'unknown' });
      }
    }
  });

  it('gives a refused argument its words only where it may have run', () => {
    const body: Body = { kind: 'error', code: 'INVALID_ARGUMENT' };
    for (const end of [lone(body), refused('INVALID_ARGUMENT')]) {
      expect(classify('write', end)).toEqual({ state: 'unknown', text: TEXT });
      expect(classify('auto', end)).toEqual({ state: 'unknown', text: TEXT });
      expect(classify('read', end)).toStrictEqual({ state: 'failed' });
    }
    expect(classify('write', headed(body))).toStrictEqual({ state: 'failed' });
    // No other code has words.
    expect(classify('write', refused('BUSY'))).toStrictEqual({ state: 'unknown' });
  });

  const response = (kind: string) => ({ kind: 'response', response: { body: { kind } } });
  const failure = (name: string) => ({ kind: 'failure', failure: name });
  const mismatch = (source: string) => ({ kind: 'version-mismatch', source });
  it.each<[string, object, string, string]>([
    ['rows', response('rows'), 'complete', 'complete'],
    ['a write', response('write'), 'complete', 'complete'],
    ['an index job', response('ddl'), 'complete', 'complete'],
    ['a plan', response('plan'), 'complete', 'complete'],
    ['a committed answer', response('committed'), 'committed', 'committed'],
    [
      'a clean stream',
      { kind: 'stream', end: { body: { kind: 'clean' } } },
      'complete',
      'complete',
    ],
    ['a cut', { kind: 'cut' }, 'cut', 'cut'],
    ['a broken connection', failure('network'), 'failed', 'unknown'],
    ['a bad answer', failure('malformed'), 'failed', 'unknown'],
    ['an answer too large', failure('too-large'), 'failed', 'unknown'],
    ['a broken worker', failure('worker'), 'failed', 'unknown'],
    ['a sink that threw', failure('sink'), 'failed', 'unknown'],
    ['a closed run', failure('aborted'), 'failed', 'unknown'],
    ['a closed client', failure('closed'), 'failed', 'unknown'],
    ['a run given up on after Stop', failure('stopped'), 'stopped', 'unknown'],
    ['a run past its deadline', failure('overdue'), 'failed', 'unknown'],
    ['a run never sent', { ...failure('closed'), neverSent: true }, 'failed', 'failed'],
    ['an answer of another version', mismatch('answer'), 'failed', 'unknown'],
    ['a refusal of our version', mismatch('refusal'), 'failed', 'failed'],
    ['a terminal refusing our version', mismatch('terminal'), 'failed', 'failed'],
  ])('tells %s', (_, end, read, other) => {
    expect(verdicts(end as RunEnd)).toStrictEqual(told(read, other));
  });
});

describe('the outcome of a run, from the bytes of its answer', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  const header = '{"kind":"header","format_version":3,"columns":["n"]}\n';
  const row = '{"kind":"row","values":[1]}\n';
  const terminal = (handle: string, body: string) =>
    `{"kind":"terminal","format_version":3,"handle":"${handle}","body":${body}}\n`;
  const error = (code: string, message: string) =>
    `{"kind":"error","code":"${code}","message":"${message}"}`;
  const argument = error('INVALID_ARGUMENT', 'The operation received an invalid argument.');
  const cancelled = (rows: number) =>
    `{"kind":"reason","reason":"cancelled","stats":{"rows_returned":${rows}}}`;
  const internal = error('INTERNAL_ERROR', 'An internal error occurred.');

  async function answered(mode: 'read' | 'write', answer: (handle: string) => string) {
    vi.useFakeTimers();
    const statement: Answer = async (_, body = '') =>
      new Response(answer(JSON.parse(body).query_handle));
    const { run } = await connected(answers(ack), { mode, statement });
    return run.done;
  }

  it.each<[string, (handle: string) => string, object, object]>([
    [
      'a lone terminal of a refused argument',
      (h) => terminal(h, argument),
      { kind: 'terminal', state: 'failed' },
      { kind: 'terminal', state: 'unknown', text: TEXT },
    ],
    [
      'an error document of a refused argument',
      () =>
        '{"format_version":3,"code":"INVALID_ARGUMENT","message":"The operation received an invalid argument."}',
      { kind: 'refused', state: 'failed' },
      { kind: 'refused', state: 'unknown', text: TEXT },
    ],
    [
      'a lone terminal of an internal error',
      (h) => terminal(h, internal),
      { kind: 'terminal', state: 'failed' },
      { kind: 'terminal', state: 'unknown' },
    ],
    [
      'an internal error after a header',
      (h) => header + row + terminal(h, internal),
      { kind: 'stream', state: 'failed' },
      { kind: 'stream', state: 'failed' },
    ],
    [
      'a lone terminal of a cancel',
      (h) => terminal(h, cancelled(0)),
      { kind: 'terminal', state: 'stopped' },
      { kind: 'terminal', state: 'stopped' },
    ],
    [
      'a cancel after a row',
      (h) => header + row + terminal(h, cancelled(1)),
      { kind: 'stream', state: 'stopped' },
      { kind: 'stream', state: 'stopped' },
    ],
    [
      'a stream that ends clean',
      (h) => header + row + terminal(h, '{"kind":"clean","stats":{"rows_returned":1}}'),
      { kind: 'stream', state: 'complete' },
      { kind: 'stream', state: 'complete' },
    ],
    [
      'a committed answer',
      (h) => `{"format_version":3,"handle":"${h}","body":{"kind":"committed"}}\n`,
      { kind: 'response', state: 'committed' },
      { kind: 'response', state: 'committed' },
    ],
    [
      'a body cut before its terminal',
      () => header + row,
      { kind: 'failure', state: 'failed' },
      { kind: 'failure', state: 'unknown' },
    ],
  ])('tells %s', async (_, answer, read, write) => {
    for (const [mode, expected] of [
      ['read', read],
      ['write', write],
    ] as const) {
      const result = await answered(mode, answer);
      expect(result).toMatchObject(expected);
      expect('text' in result).toBe('text' in expected);
    }
  });
});
