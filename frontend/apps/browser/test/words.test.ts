import type { RunResult } from '@grax/client';
import { describe, expect, it } from 'vitest';
import { words } from '../src/format/words.ts';

const UNKNOWN =
  'This statement may or may not have changed data. Check the data before you run it again: a second run could write twice.';

const CANCELLED = 'The server ended the answer because the statement was cancelled.';
const UNCHANGED = 'No nodes, relationships or properties were changed.';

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
      ['Cut at 10,000 rows. There may be more rows.'],
    ],
    [
      'a cut by bytes',
      result({ kind: 'cut', limit: 'bytes', state: 'cut' }),
      'Cut',
      ['Cut at 50 MiB. There may be more rows.'],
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
      ['The server ended the answer at the time limit.'],
    ],
    [
      'a refusal',
      result({ kind: 'refused', error: { code: 'SYNTAX_ERROR', message: 'No.' }, state: 'failed' }),
      'Failed',
      ['No. (SYNTAX_ERROR)'],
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
    expect(words(end, 0)).toEqual({ mark, said });
  });

  const lost = result({ kind: 'failure', failure: 'network', state: 'unknown' });
  const terminated = stream({ kind: 'reason', reason: 'administrative_termination' }, 'stopped');
  const MISSING = 'Rows may be missing.';

  it.each<[string, RunResult, string[]]>([
    ['a clean stream', stream({ kind: 'clean' }, 'complete'), []],
    [
      'a cut',
      result({ kind: 'cut', limit: 'rows', state: 'cut' }),
      ['Cut at 10,000 rows. There may be more rows.'],
    ],
    [
      'a termination',
      terminated,
      ['The server ended the answer because an administrator terminated the statement.', MISSING],
    ],
    ['a connection lost', lost, ['The connection to the server broke.', MISSING, UNKNOWN]],
  ])('says it of %s after rows have come', (_, end, said) => {
    expect(words(end, 2).said).toEqual(said);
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
    const of = (state: string) => words(result({ kind: 'failure', failure, state }), 0);
    expect(of('unknown')).toEqual({ mark: 'Outcome unknown', said: [said, UNKNOWN] });
    expect(of('failed')).toEqual({ mark: 'Failed', said: [said] });
  });
});
