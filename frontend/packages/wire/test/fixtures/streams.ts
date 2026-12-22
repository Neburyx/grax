import {
  createStreamFold,
  decodeRecord,
  decodeTerminal,
  TERMINAL_REASONS,
  type Terminal,
  type TerminalBody,
} from '../../src/index.ts';

const HANDLE = 'ABEiM0RVZneImaq7zN3u_w';
const DEADLINE = { timeoutMs: 5000n, clamped: false };

const clean = (rows: bigint): TerminalBody => ({ kind: 'clean', rowsReturned: rows });
const failure: TerminalBody = {
  kind: 'error',
  code: 'INTERNAL_ERROR',
  message: 'An internal error occurred.',
};
const ended = (body: TerminalBody): Terminal => ({
  handle: HANDLE,
  effectiveDeadline: DEADLINE,
  body,
});

const header = { kind: 'header', columns: ['n'] } as const;
const row = (value: number) => ({ kind: 'row', values: [{ type: 'int', value }] }) as const;

/** A stream of one column, its records and how it ends. */
const stream = (values: number[], body: TerminalBody) => ({
  records: [header, ...values.map(row), { kind: 'terminal', ...ended(body) }],
  end: { ...ended(body), delivered: values.length, lone: false },
});

/** A whole stream as written: every line, the last one included, ends in a newline. */
export function readStream(text: string) {
  if (!text.endsWith('\n')) throw new Error('the last line has no newline');
  const records = text.slice(0, -1).split('\n').map(decodeRecord);
  const fold = createStreamFold();
  for (const record of records) fold.push(record);
  return { records, end: fold.end() };
}

const reasons = TERMINAL_REASONS.map(
  (reason) => [reason, { kind: 'reason', reason, rowsReturned: 1n } as const] as const,
);
const AAA = 'AAAAAAAAAAAAAAAAAAAAAA';

export const STREAM_DECODERS = [
  {
    decode: decodeRecord,
    expected: {
      'ndjson.header': header,
      'ndjson.row': row(1),
      'ndjson.terminal_clean': {
        kind: 'terminal',
        handle: AAA,
        effectiveDeadline: null,
        body: clean(3n),
      },
    },
    refused: {
      'control.unsupported_version_ndjson_header': 'version-mismatch' as const,
      'control.unsupported_version_ndjson_terminal': 'version-mismatch' as const,
    },
  },
  {
    decode: decodeTerminal,
    expected: {
      'control.terminal_clean': { handle: null, effectiveDeadline: null, body: clean(3n) },
      'control.terminal_error': ended(failure),
      ...Object.fromEntries(
        reasons.map(([name, body]) => [`control.terminal_reason_${name}`, ended(body)]),
      ),
    },
    refused: { 'control.unsupported_version_terminal_envelope': 'version-mismatch' as const },
  },
  {
    decode: readStream,
    expected: {
      'control.stream_clean': stream([1, 2], clean(2n)),
      'control.stream_empty_rows': stream([], clean(0n)),
      'control.stream_mid_stream_error': stream([1], failure),
      ...Object.fromEntries(
        reasons.map(([name, body]) => [`control.stream_reason_${name}`, stream([1], body)]),
      ),
    },
    refused: {},
  },
];
