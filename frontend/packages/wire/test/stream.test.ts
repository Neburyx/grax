import { describe, expect, it } from 'vitest';
import {
  createStreamFold,
  decodeRecord,
  TERMINAL_REASONS,
  WireError,
  type WireErrorKind,
} from '../src/index.ts';
import { clean, failed, header, row, stopped, terminal } from './text.ts';

const fold = (lines: string[]) => {
  const stream = createStreamFold();
  for (const line of lines) stream.push(decodeRecord(line));
  return stream.end();
};
const broken = (lines: string[], kind: WireErrorKind) =>
  expect(() => fold(lines)).toThrow(new WireError(kind));

/** The bodies that declare a count: a clean one and one for each reason. */
const counted = [
  ['clean', clean],
  ...TERMINAL_REASONS.map((name) => [name, stopped.bind(null, name)]),
] as [string, (count: number) => string][];
const reasons = TERMINAL_REASONS.map((name) => [name] as const);
const everyBody: [string, string][] = [
  ['error', failed()],
  ...counted.map(([name, body]): [string, string] => [name, body(0)]),
];

describe('a complete stream', () => {
  it.each(counted)('ends as %s with the rows counted', (name, body) => {
    expect(fold([header(), row(), row(), terminal(body(2))])).toMatchObject({
      body: { kind: name === 'clean' ? 'clean' : 'reason', rowsReturned: 2n },
      delivered: 2,
      lone: false,
    });
    expect(fold([header(), terminal(body(0))])).toMatchObject({ delivered: 0 });
  });

  it('ends as a failure with the server code, message and the rows before it', () => {
    expect(fold([header(), row(), terminal(failed())])).toEqual({
      handle: null,
      effectiveDeadline: null,
      body: { kind: 'error', code: 'INTERNAL_ERROR', message: 'An internal error occurred.' },
      delivered: 1,
      lone: false,
    });
  });

  it('may be one lone error terminal', () => {
    expect(fold([terminal(failed())])).toMatchObject({
      body: { kind: 'error' },
      delivered: 0,
      lone: true,
    });
  });

  it.each(reasons)('may be one lone %s terminal, which declares no row', (reason) => {
    expect(fold([terminal(stopped(reason))])).toMatchObject({ body: { reason }, lone: true });
    broken([terminal(stopped(reason, 1))], 'row-shape');
  });
});

describe('a broken stream', () => {
  it('has no row before the header', () => {
    broken([row(), header(), terminal(clean(1))], 'missing-header');
    broken([row()], 'missing-header');
  });

  it('has no clean terminal without a header', () => {
    broken([terminal(clean())], 'missing-header');
  });

  it('has one header', () => {
    broken([header(), header(), terminal(clean())], 'duplicate-header');
    broken([header(), row(), header()], 'duplicate-header');
  });

  it('does not end without a terminal', () => {
    broken([], 'missing-header');
    broken([header()], 'missing-terminal');
    broken([header(), row()], 'missing-terminal');
  });

  it.each(everyBody)('takes nothing after the terminal: %s', (_, body) => {
    for (const after of [header(), row(), terminal(body), terminal(failed())]) {
      broken([header(), terminal(body), after], 'trailing-record');
    }
  });

  it('takes nothing after a lone terminal', () => {
    for (const after of [header(), row(), terminal(failed()), terminal(clean())]) {
      broken([terminal(failed()), after], 'trailing-record');
    }
  });

  it('has rows as wide as its header', () => {
    broken([header(), row('[1,2]')], 'row-shape');
    broken([header(), row('[]')], 'row-shape');
    broken([header('[]'), row()], 'row-shape');
    expect(fold([header('[]'), row('[]'), terminal(clean(1))]).delivered).toBe(1);
  });

  it.each(counted)('has the count that its %s terminal declares', (_, body) => {
    broken([header(), row(), terminal(body(2))], 'row-shape');
    broken([header(), row(), terminal(body(0))], 'row-shape');
    broken([header(), terminal(body(1))], 'row-shape');
  });

  it('reports a record after the terminal before a wrong count', () => {
    broken([header(), terminal(clean(1)), row()], 'trailing-record');
  });

  it('stays broken', () => {
    const stream = createStreamFold();
    stream.push(decodeRecord(header()));
    expect(() => stream.push(decodeRecord(header()))).toThrow(new WireError('duplicate-header'));
    for (const line of [row(), terminal(failed())]) {
      expect(() => stream.push(decodeRecord(line))).toThrow(new WireError('duplicate-header'));
    }
    expect(() => stream.end()).toThrow(new WireError('duplicate-header'));
  });

  it('gives no result once a record has followed the terminal', () => {
    const stream = createStreamFold();
    for (const line of [header(), terminal(failed())]) stream.push(decodeRecord(line));
    expect(() => stream.push(decodeRecord(row()))).toThrow(new WireError('trailing-record'));
    expect(() => stream.end()).toThrow(new WireError('trailing-record'));
  });
});
