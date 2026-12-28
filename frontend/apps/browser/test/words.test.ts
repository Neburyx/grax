import { classify, type Failure, type RunEnd, type RunResult, type State } from '@grax/client';
import type { ErrorCode, ResponseBody, TerminalReason } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { type Sent, words } from '../src/format/words.ts';

const UNKNOWN =
  'This statement may or may not have changed data. Check the data before you run it again: a second run could write twice.';

const CANCELLED = 'The server ended the answer because the statement was cancelled.';
const UNCHANGED = 'No nodes, relationships or properties were changed.';
const KEEPS =
  'Grax keeps at most 10,000 rows or 50 MiB of a result in this page. The page stopped receiving rows and requested cancellation. Add a LIMIT, or count and group in the statement.';
const AT = 'The server ended the answer at the time limit.';
const ASKED = `${AT} The page asked for 20 s.`;
const ASKED_READ = `${AT} The page asked for 300 s.`;
const MISSING = 'Rows may be missing.';
const REFUSED = 'The statement was refused or may already have run.';
const READ_REFUSES = 'This run was read-only: a statement that changes data is refused.';

const READ: Sent = { mode: 'read', deadlineMs: 300_000 };
const AUTO: Sent = { mode: 'auto', deadlineMs: 20_000 };

const response = (body: object, state = 'complete', rowsDropped = 0) =>
  ({ kind: 'response', response: { body }, rowsDropped, state }) as unknown as RunResult;
const table = (kind: string, rows: unknown[] = [[1]], columns = ['a']) => ({ kind, columns, rows });
const NONE = 'The statement completed with no rows to show.';
const DROPPED = 'Only the first 10,000 rows are shown; 1,234 more are not.';
const stream = (body: object, state: string) =>
  ({ kind: 'stream', end: { body }, state }) as unknown as RunResult;
const result = (rest: object) => rest as unknown as RunResult;
const plan = (profile: object | null) => ({ kind: 'plan', plan: { segments: [{ profile }] } });

describe('the words for an end', () => {
  it.each([
    ['rows', response(table('rows')), 'Complete', []],
    ['a write', response(table('write')), 'Saved', []],
    ['a write with no rows', response(table('write', [])), 'Saved', [NONE]],
    [
      'a write that returns nothing',
      response(table('write', [[]], []), 'complete', 1),
      'Saved',
      [NONE],
    ],
    ['more rows than are kept', response(table('rows'), 'complete', 1234), 'Complete', [DROPPED]],
    [
      'one row more than is kept',
      response(table('rows'), 'complete', 1),
      'Complete',
      ['Only the first 10,000 rows are shown; 1 more is not.'],
    ],
    [
      'a write of more rows than are kept',
      response(table('write'), 'complete', 1234),
      'Saved',
      [DROPPED, 'The write was saved.'],
    ],
    [
      'an index',
      response({ kind: 'ddl', jobId: 7, state: 'building' }),
      'Saved',
      ['Index job 7: building.'],
    ],
    ['a plan', response(plan(null)), 'Complete', ['Plan only, nothing ran.']],
    [
      'a profile',
      response(plan({})),
      'Complete',
      ['The statement ran; any changes it made were committed.'],
    ],
    [
      'no details',
      response({ kind: 'committed' }, 'committed'),
      'Saved, no details',
      ['The statement committed. The server could not return its result details.'],
    ],
    [
      'a cut by rows',
      result({ kind: 'cut', limit: 'rows', state: 'cut' }),
      'Cut',
      ['Cut at 10,000 rows. There may be more rows.', KEEPS],
    ],
    [
      'a cut by bytes',
      result({ kind: 'cut', limit: 'bytes', state: 'cut' }),
      'Cut',
      ['Cut at 50 MiB. There may be more rows.', KEEPS],
    ],
    ['a clean stream with no row', stream({ kind: 'clean' }, 'complete'), 'Complete', [NONE]],
    [
      'a termination',
      stream({ kind: 'reason', reason: 'administrative_termination' }, 'stopped'),
      'Stopped',
      ['The server ended the answer because an administrator terminated the statement.'],
    ],
    [
      'a cancel the server ended the answer for',
      result({
        kind: 'terminal',
        end: { body: { kind: 'reason', reason: 'cancelled' } },
        state: 'stopped',
      }),
      'Stopped',
      [CANCELLED, UNCHANGED],
    ],
    [
      'a refusal as cancelled',
      result({ kind: 'refused', error: { code: 'CANCELLED', message: 'x' }, state: 'stopped' }),
      'Stopped',
      [CANCELLED, UNCHANGED],
    ],
    [
      'a write given up on after Stop',
      result({ kind: 'failure', failure: 'stopped', state: 'unknown' }),
      'Outcome unknown',
      [
        'Stopped waiting for the answer. The page asked the server to cancel; the statement may still be running there.',
        UNKNOWN,
      ],
    ],
    [
      'a deadline as a code',
      stream({ kind: 'error', code: 'DEADLINE_EXCEEDED', message: 'x' }, 'deadline'),
      'Time limit reached',
      [
        ASKED,
        'If this statement only reads, turn on Read-only and run it again. A read-only run asks for up to 5 minutes.',
      ],
    ],
    [
      'a refusal',
      result({ kind: 'refused', error: { code: 'SYNTAX_ERROR', message: 'No.' }, state: 'failed' }),
      'Failed',
      ['No. (SYNTAX_ERROR)', UNCHANGED],
    ],
    [
      'a second copy refused',
      result({
        kind: 'refused',
        error: { code: 'INVALID_ARGUMENT', message: 'Bad.' },
        state: 'unknown',
        text: 'the statement was refused or may already have run',
      }),
      'Outcome unknown',
      ['Bad. (INVALID_ARGUMENT)', UNKNOWN, 'The statement was refused or may already have run.'],
    ],
    [
      'another version',
      result({ kind: 'version-mismatch', source: 'answer', state: 'unknown' }),
      'Outcome unknown',
      ['This server and this page speak different wire versions. Reload the page.', UNKNOWN],
    ],
    [
      'nothing sent',
      result({ kind: 'failure', failure: 'worker', neverSent: true, state: 'failed' }),
      'Failed',
      ['Nothing was sent. Reload the page.'],
    ],
  ])('says it of %s', (_, end, mark, said) => {
    // An answer with rows dropped is whole in its mark and not in its rows.
    const partial = said[0]?.startsWith('Only the first') ? { partial: true } : {};
    const suggest = mark === 'Time limit reached' ? { suggest: true } : {};
    expect(words(end, AUTO, 0)).toStrictEqual({ mark, said, ...partial, ...suggest });
  });

  const lost = result({ kind: 'failure', failure: 'network', state: 'unknown' });
  const terminated = stream({ kind: 'reason', reason: 'administrative_termination' }, 'stopped');

  it.each<[string, RunResult, string[]]>([
    ['a clean stream', stream({ kind: 'clean' }, 'complete'), []],
    [
      'a cut',
      result({ kind: 'cut', limit: 'rows', state: 'cut' }),
      ['Cut at 10,000 rows. There may be more rows.', KEEPS],
    ],
    [
      'a termination',
      terminated,
      ['The server ended the answer because an administrator terminated the statement.', MISSING],
    ],
    ['a connection lost', lost, ['The connection to the server broke.', MISSING, UNKNOWN]],
  ])('says it of %s after rows have come', (_, end, said) => {
    expect(words(end, AUTO, 2).said).toEqual(said);
  });

  it.each([
    ['network', 'The connection to the server broke.'],
    ['malformed', "The server's answer could not be read."],
    ['too-large', 'The server sent more than the page accepts.'],
    ['aborted', 'The request was abandoned.'],
    ['overdue', 'No complete answer came in time.'],
    ['worker', "The page's background task stopped. Reload the page."],
    ['sink', 'The page could not take the rows.'],
    ['closed', 'The page closed the request.'],
  ])('says of a failure %s what it was, and of a write that it is not known', (failure, said) => {
    const of = (state: string, sent: Sent) =>
      words(result({ kind: 'failure', failure, state }), sent, 0);
    expect(of('unknown', AUTO)).toEqual({ mark: 'Outcome unknown', said: [said, UNKNOWN] });
    expect(of('failed', READ)).toEqual({ mark: 'Failed', said: [said] });
  });
});

/*
 * Every end there is, of a read and of another statement, with and without rows. Which state each
 * has is the client's own verdict, so no pair is written down that cannot be; the words are written
 * out. A list typed by its kinds does not compile once a kind is new.
 */

const MARKS: Record<State, string> = {
  complete: 'Complete',
  cut: 'Cut',
  committed: 'Saved, no details',
  stopped: 'Stopped',
  deadline: 'Time limit reached',
  failed: 'Failed',
  unknown: 'Outcome unknown',
};

/** What the state adds, after a read and after another statement. */
const ADDED: Record<State, [read: string[], other: string[]]> = {
  complete: [[], []],
  cut: [[], []],
  committed: [[], []],
  stopped: [[], [UNCHANGED]],
  deadline: [[], [UNCHANGED]],
  failed: [[], [UNCHANGED]],
  unknown: [[], [UNKNOWN]],
};

const MODES = [
  [READ, 0],
  [AUTO, 1],
] as const;

const end = (rest: object) => ({ status: 200, ...rest }) as unknown as RunEnd;
const of = (ran: RunEnd, sent: Sent, rows = 0) =>
  words({ ...ran, ...classify(sent.mode, ran) } as RunResult, sent, rows);
const terminal = (kind: 'stream' | 'terminal', body: object, effectiveDeadline?: object) =>
  end({ kind, end: { body, lone: kind === 'terminal', effectiveDeadline } });
const stateOf = (ran: RunEnd, sent: Sent) => classify(sent.mode, ran).state;

/** What a read adds to the code a refused change has, whichever way the code came. */
const readOnly = (body: object, column: 0 | 1) =>
  'code' in body && body.code === 'INVALID_QUERY' && column === 0 ? [READ_REFUSES] : [];

const NARROW = 'The console asks for up to 5 minutes. Narrow the statement or add a LIMIT.';
const SUGGESTS =
  'If this statement only reads, turn on Read-only and run it again. A read-only run asks for up to 5 minutes.';
/** What a reached limit adds, after everything else: what to do, by the mode sent. */
const late = (state: State, column: 0 | 1) =>
  state === 'deadline' ? [[NARROW, SUGGESTS][column]] : [];

/**
 * An end that says one sentence of its own, in every way there is to get it: as a refusal or a lone
 * terminal, and after a header, which only a read has sent, with rows and with none.
 */
function server(refusal: RunEnd | undefined, body: object, sentence: (column: 0 | 1) => string) {
  for (const [sent, column] of MODES) {
    for (const ran of [...(refusal ? [refusal] : []), terminal('terminal', body)]) {
      const state = stateOf(ran, sent);
      const doubt = 'code' in body && body.code === 'INVALID_ARGUMENT' && column === 1;
      expect(of(ran, sent)).toEqual({
        mark: MARKS[state],
        said: [
          sentence(column),
          ...readOnly(body, column),
          ...ADDED[state][column],
          ...(doubt ? [REFUSED] : []),
          ...late(state, column),
        ],
        ...(state === 'deadline' && column === 1 && { suggest: true }),
      });
    }
    // Its verdict is a read's whatever was sent, and it says nothing of what was not changed.
    const stream = terminal('stream', body);
    const state = stateOf(stream, sent);
    const said = [sentence(column), ...readOnly(body, column)];
    const offered = state === 'deadline' && column === 1 && { suggest: true };
    const last = late(state, column);
    expect(of(stream, sent)).toEqual({
      mark: MARKS[state],
      said: [...said, ...last],
      ...offered,
    });
    expect(of(stream, sent, 2)).toEqual({
      mark: state === 'failed' ? 'Ended early' : MARKS[state],
      said: [...said, MISSING, ...last],
      ...offered,
    });
  }
}

const no = (code: string) => `No. (${code})`;
/** `DEADLINE_EXCEEDED` is said by what was sent, below. */
const CODES: Record<Exclude<ErrorCode, 'DEADLINE_EXCEEDED'>, string> = {
  SYNTAX_ERROR: no('SYNTAX_ERROR'),
  UNSUPPORTED_STATEMENT: no('UNSUPPORTED_STATEMENT'),
  UNSUPPORTED_VERSION: no('UNSUPPORTED_VERSION'),
  UNDEFINED_VARIABLE: no('UNDEFINED_VARIABLE'),
  UNKNOWN_FUNCTION: no('UNKNOWN_FUNCTION'),
  INVALID_QUERY: no('INVALID_QUERY'),
  REQUEST_TOO_LARGE: no('REQUEST_TOO_LARGE'),
  UNKNOWN_PARAMETER: no('UNKNOWN_PARAMETER'),
  TYPE_ERROR: no('TYPE_ERROR'),
  DDL_REQUIRES_AUTO_COMMIT: no('DDL_REQUIRES_AUTO_COMMIT'),
  WRITE_TOO_LARGE: no('WRITE_TOO_LARGE'),
  ARITHMETIC_OVERFLOW: no('ARITHMETIC_OVERFLOW'),
  NODE_NOT_FOUND: no('NODE_NOT_FOUND'),
  MISSING_ENDPOINT: no('MISSING_ENDPOINT'),
  INDEX_ENCODING_ERROR: no('INDEX_ENCODING_ERROR'),
  INDEX_ALREADY_EXISTS: no('INDEX_ALREADY_EXISTS'),
  INDEX_NOT_FOUND: no('INDEX_NOT_FOUND'),
  EDGE_NOT_FOUND: no('EDGE_NOT_FOUND'),
  NODE_HAS_EDGES: no('NODE_HAS_EDGES'),
  CANCELLED,
  INVALID_ARGUMENT: no('INVALID_ARGUMENT'),
  BUSY: no('BUSY'),
  IO_ERROR: no('IO_ERROR'),
  STORAGE_UNAVAILABLE: no('STORAGE_UNAVAILABLE'),
  CORRUPTION: no('CORRUPTION'),
  INTERNAL_ERROR: no('INTERNAL_ERROR'),
  CODEC_ERROR: no('CODEC_ERROR'),
  CAPACITY_ERROR: no('CAPACITY_ERROR'),
  RESOURCE_LIMIT: no('RESOURCE_LIMIT'),
  RESPONSE_BUFFER_OVERFLOW: no('RESPONSE_BUFFER_OVERFLOW'),
  DATABASE_BUSY: no('DATABASE_BUSY'),
  SCHEDULER_ALREADY_RUNNING: no('SCHEDULER_ALREADY_RUNNING'),
  SCHEDULER_PANICKED: no('SCHEDULER_PANICKED'),
  SCHEDULER_STOPPED: no('SCHEDULER_STOPPED'),
  ALREADY_SERVING: no('ALREADY_SERVING'),
  INVALID_CONFIGURATION: no('INVALID_CONFIGURATION'),
  UNSUPPORTED_FILE: no('UNSUPPORTED_FILE'),
  MIGRATION_REQUIRED: no('MIGRATION_REQUIRED'),
  INDEX_JOB_NOT_FOUND: no('INDEX_JOB_NOT_FOUND'),
  NOT_PERMITTED: no('NOT_PERMITTED'),
  OUTCOME_UNKNOWN: no('OUTCOME_UNKNOWN'),
};

const REASONS: Record<Exclude<TerminalReason, 'deadline'>, string> = {
  cancelled: CANCELLED,
  administrative_termination:
    'The server ended the answer because an administrator terminated the statement.',
  disconnect: 'The server ended the answer because the connection was lost.',
  commit_critical: 'The server ended the answer while a commit was under way.',
};

const FAILURES: Record<Failure, string> = {
  network: 'The connection to the server broke.',
  malformed: "The server's answer could not be read.",
  'too-large': 'The server sent more than the page accepts.',
  aborted: 'The request was abandoned.',
  stopped:
    'Stopped waiting for the answer. The page asked the server to cancel; the statement may still be running there.',
  overdue: 'No complete answer came in time.',
  worker: "The page's background task stopped. Reload the page.",
  sink: 'The page could not take the rows.',
  closed: 'The page closed the request.',
};

const BODIES: Record<ResponseBody['kind'], [body: object, mark: string, said: string[]]> = {
  rows: [table('rows'), 'Complete', []],
  write: [table('write'), 'Saved', []],
  ddl: [{ kind: 'ddl', jobId: 7, state: 'building' }, 'Saved', ['Index job 7: building.']],
  plan: [plan(null), 'Complete', ['Plan only, nothing ran.']],
  committed: [
    { kind: 'committed' },
    'Saved, no details',
    ['The statement committed. The server could not return its result details.'],
  ],
};

describe('a failed run with a part of its plan', () => {
  const PARTIAL = 'The plan shows what was measured up to then.';
  const refused = (code: ErrorCode, partialPlan: object | null) =>
    end({ kind: 'refused', error: { code, message: 'No.', partialPlan } });

  it.each<[ErrorCode, string, string, string[]]>([
    ['RESOURCE_LIMIT', 'Outcome unknown', 'No. (RESOURCE_LIMIT)', [UNKNOWN]],
    // At the commit, after which the change may be there.
    ['IO_ERROR', 'Outcome unknown', 'No. (IO_ERROR)', [UNKNOWN]],
    ['CANCELLED', 'Stopped', CANCELLED, [UNCHANGED]],
    ['DEADLINE_EXCEEDED', 'Time limit reached', ASKED, [UNCHANGED, SUGGESTS]],
  ])('says of %s the error, what the plan holds and no outcome of its own', (...row) => {
    const [code, mark, first, after] = row;
    expect(of(refused(code, { segments: [] }), AUTO)).toMatchObject({
      mark,
      said: [first, PARTIAL, ...after],
    });
    expect(of(refused(code, null), AUTO).said).toEqual([first, ...after]);
  });
});

describe('the words for every end', () => {
  it('for a profile sent read-only, which changed nothing', () => {
    expect(words(response(plan({})), READ, 0).said).toEqual([
      'The statement ran. It was sent read-only, so it changed nothing.',
    ]);
    expect(words(response(plan(null)), READ, 0).said).toEqual(['Plan only, nothing ran.']);
  });

  it.each(Object.entries(CODES))('for the code %s', (code, sentence) => {
    const refusal = end({ kind: 'refused', error: { code, message: 'No.' } });
    server(refusal, { kind: 'error', code, message: 'No.' }, () => sentence);
  });

  // Said as a failure it would add that nothing was changed, which is not known.
  it('for a change whose outcome is unknown, refused or as a lone terminal', () => {
    const code = 'OUTCOME_UNKNOWN';
    const body = { kind: 'error', code, message: 'No.' };
    for (const ran of [
      end({ kind: 'refused', error: { code, message: 'No.' } }),
      terminal('terminal', body),
    ]) {
      expect(of(ran, AUTO)).toEqual({ mark: 'Outcome unknown', said: [no(code), UNKNOWN] });
    }
  });

  it('for the code of the time limit', () => {
    const code = 'DEADLINE_EXCEEDED';
    const refusal = end({ kind: 'refused', error: { code, message: 'No.' } });
    server(
      refusal,
      { kind: 'error', code, message: 'No.' },
      (column) => [ASKED_READ, ASKED][column] ?? '',
    );
  });

  it.each(Object.entries(REASONS))('for the reason %s', (reason, sentence) => {
    server(undefined, { kind: 'reason', reason }, () => sentence);
  });

  it('for the reason of the time limit', () => {
    const body = { kind: 'reason', reason: 'deadline' };
    server(undefined, body, (column) => [ASKED_READ, ASKED][column] ?? '');
  });

  // The other two kinds of a terminal body are the codes and the reasons above.
  it('says a clean stream has no rows only when none came', () => {
    for (const [sent] of MODES) {
      const ran = terminal('stream', { kind: 'clean' });
      expect(of(ran, sent)).toEqual({ mark: 'Complete', said: [NONE] });
      expect(of(ran, sent, 2)).toEqual({ mark: 'Complete', said: [] });
    }
  });

  it.each(Object.entries(FAILURES))('for the failure %s', (failure, sentence) => {
    for (const [sent, column] of MODES) {
      const ran = end({ kind: 'failure', failure });
      const state = stateOf(ran, sent);
      for (const rows of [0, 2]) {
        expect(of(ran, sent, rows)).toEqual({
          mark: rows && state === 'failed' ? 'Ended early' : MARKS[state],
          said: [sentence, ...(rows ? [MISSING] : []), ...ADDED[state][column]],
        });
      }
      // Nothing sent is nothing changed, and is not said twice.
      expect(of(end({ kind: 'failure', failure, neverSent: true }), sent)).toEqual({
        mark: 'Failed',
        said: ['Nothing was sent. Reload the page.'],
      });
    }
  });

  const VERSIONS = 'This server and this page speak different wire versions. Reload the page.';
  const version = { kind: 'error', code: 'UNSUPPORTED_VERSION', message: 'No.' };
  const SOURCES: Record<
    Extract<RunEnd, { kind: 'version-mismatch' }>['source'],
    [rest: object, read: string[], other: string[]][]
  > = {
    answer: [[{}, [], [UNKNOWN]]],
    refusal: [[{}, [], [UNCHANGED]]],
    terminal: [
      [{ end: { body: version, lone: true } }, [], [UNCHANGED]],
      // After a header, which only a read sends.
      [{ end: { body: version, lone: false } }, [], []],
    ],
  };
  it.each(Object.entries(SOURCES))('for another version, from the %s', (source, cases) => {
    for (const [rest, ...added] of cases) {
      for (const [sent, column] of MODES) {
        const ran = end({ kind: 'version-mismatch', source, ...rest });
        expect(of(ran, sent)).toEqual({
          mark: MARKS[stateOf(ran, sent)],
          said: [VERSIONS, ...(added[column] ?? [])],
        });
      }
    }
  });

  it.each(Object.values(BODIES))('for a whole answer: %o', (body, mark, said) => {
    for (const [sent] of MODES) {
      const ran = end({ kind: 'response', response: { body }, rowsDropped: 0 });
      expect(of(ran, sent)).toEqual({ mark, said });
    }
  });

  const CUTS: Record<Extract<RunEnd, { kind: 'cut' }>['limit'], string> = {
    rows: 'Cut at 10,000 rows. There may be more rows.',
    bytes: 'Cut at 50 MiB. There may be more rows.',
  };
  it.each(Object.entries(CUTS))('for a cut at the limit of %s', (limit, sentence) => {
    for (const [sent] of MODES) {
      for (const rows of [0, 2]) {
        const ran = end({ kind: 'cut', limit });
        expect(of(ran, sent, rows)).toEqual({ mark: 'Cut', said: [sentence, KEEPS] });
      }
    }
  });

  it('offers Read-only for the usual limit only, and for no other end', () => {
    const reached = terminal('terminal', { kind: 'reason', reason: 'deadline' });
    const usual = of(reached, AUTO);
    expect([usual.suggest, usual.said.at(-1)]).toEqual([true, SUGGESTS]);
    // A limit that was raised, or that the server cut below what was raised.
    const raised: Sent = { mode: 'auto', deadlineMs: 60_000 };
    const cut = terminal(
      'terminal',
      { kind: 'reason', reason: 'deadline' },
      { timeoutMs: 5_000n, clamped: true },
    );
    for (const ran of [reached, cut]) {
      expect(of(ran, raised).suggest).toBeUndefined();
      expect(of(ran, raised).said).not.toContain(SUGGESTS);
    }
    // The server's cut of the usual one still counts.
    expect(of(cut, AUTO).suggest).toBe(true);
    for (const ran of [
      end({ kind: 'cut', limit: 'rows' }),
      end({ kind: 'failure', failure: 'overdue' }),
      end({ kind: 'failure', failure: 'network' }),
    ]) {
      for (const sent of [AUTO, READ]) {
        expect(of(ran, sent).suggest).toBeUndefined();
        expect(of(ran, sent).said).not.toContain(NARROW);
        expect(of(ran, sent).said).not.toContain(SUGGESTS);
      }
    }
  });

  const limit = (timeoutMs: bigint, clamped = false) => ({ timeoutMs, clamped });
  const at = (time: string) => `The server ended the answer at the ${time} time limit.`;
  it.each<[string, object | null, Sent, string]>([
    ['the one asked for', limit(20_000n), AUTO, at('20 s')],
    ['one clamped', limit(1_500n, true), AUTO, at('1.5 s')],
    ['one raised', limit(300_000n), AUTO, at('300 s')],
    ['one with a part of a second', limit(1_050n, true), AUTO, at('1.05 s')],
    ['one of a read, cut shorter than it asked', limit(5_000n, true), READ, at('5 s')],
    ['none reported', null, AUTO, ASKED],
    ['none reported of a read', null, READ, ASKED_READ],
    ['none reported nor asked for', null, { mode: 'read' }, AT],
  ])('says the time limit: %s', (_, effective, sent, sentence) => {
    const bodies = [
      { kind: 'reason', reason: 'deadline' },
      { kind: 'error', code: 'DEADLINE_EXCEEDED', message: 'No.' },
    ];
    for (const body of bodies) {
      const ran = terminal('terminal', body, effective ?? undefined);
      expect(of(ran, sent).said[0]).toBe(sentence);
    }
  });
});
