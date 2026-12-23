import { afterEach, describe, expect, it, vi } from 'vitest';
import { execute } from '../src/execute.ts';
import type { FromWorker } from '../src/protocol.ts';

const HANDLE = 'ABEiM0RVZneImaq7zN3u_w';
const meta = `"format_version":2,"handle":"${HANDLE}"`;
const header = '{"kind":"header","format_version":2,"columns":["é"]}\n';
const row = '{"kind":"row","values":[1]}\n';
const clean = (rows: number) =>
  `{"kind":"terminal",${meta},"body":{"kind":"clean","stats":{"rows_returned":${rows}}}}\n`;
const failed = `{"kind":"terminal",${meta},"body":{"kind":"error","code":"SYNTAX_ERROR","message":"The statement is not valid."}}\n`;
const refused =
  '{"format_version":2,"code":"SYNTAX_ERROR","message":"The statement is not valid."}';
const response = `{${meta},"body":{"kind":"committed"}}`;

/** A header whose column name holds a byte that no UTF-8 text has. */
const notUtf8 = new TextEncoder().encode(header).map((byte) => (byte === 0xc3 ? 0xff : byte));

/** Runs against an answer that arrives in these pieces, and returns what was posted. */
async function run(pieces: (string | Uint8Array)[], status = 200, signal?: AbortSignal) {
  const body = new ReadableStream({
    start(stream) {
      for (const piece of pieces) {
        stream.enqueue(typeof piece === 'string' ? new TextEncoder().encode(piece) : piece);
      }
      stream.close();
    },
  });
  const asked = vi.fn(async () => new Response(body, { status }));
  vi.stubGlobal('fetch', asked);
  const posted: FromWorker[] = [];
  await execute(
    { type: 'start', runId: 7, queryHandle: HANDLE, body: 'the body' },
    signal ?? new AbortController().signal,
    (message) => posted.push(message),
  );
  const last = posted.at(-1);
  return { asked, posted, end: last?.type === 'end' ? last.end : undefined };
}

afterEach(() => vi.unstubAllGlobals());

describe('a run in the worker', () => {
  it('asks for NDJSON', async () => {
    const { asked } = await run([response]);
    expect(asked).toHaveBeenCalledWith('/query', expect.objectContaining({ body: 'the body' }));
    expect(asked.mock.calls[0]).toMatchObject([
      '/query',
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Accept: 'application/x-ndjson' },
      },
    ]);
  });

  it('posts the header, the rows of each piece and the end, with exact byte lengths', async () => {
    const bytes = new TextEncoder().encode(`${header}${row}`);
    // Cut inside the two bytes of the column name.
    const cut = bytes.indexOf(0xc3) + 1;
    const pieces = [bytes.subarray(0, cut), bytes.subarray(cut), row, clean(2)];
    const { posted, end } = await run(pieces);
    expect(posted.map((message) => message.type)).toEqual([
      'response',
      'header',
      'rows',
      'rows',
      'end',
    ]);
    expect(posted[1]).toMatchObject({ columns: ['é'], bytes: header.length + 1 });
    expect(posted[2]).toMatchObject({ bytes: [row.length] });
    expect(end).toMatchObject({ kind: 'stream', status: 200, end: { delivered: 2 } });
  });

  it.each<[string, string[], string]>([
    ['a stream that failed', [header, failed], 'stream'],
    ['a lone terminal', [failed], 'terminal'],
    ['an error document', [refused], 'refused'],
    ['a response', [response], 'response'],
  ])('reads %s by its shape, whatever the status', async (_, pieces, kind) => {
    expect((await run(pieces, 500)).end).toMatchObject({ kind, status: 500 });
  });

  it.each<[string, (string | Uint8Array)[]]>([
    ['nothing', []],
    ['text that is not JSON', ['<html>']],
    ['bytes that are not UTF-8', [notUtf8, clean(0)]],
    ['no terminal', [header, row]],
    ['a terminal without its newline', [header, clean(0).trimEnd()]],
    ['a row count that does not match', [header, row, clean(2)]],
    ['a record after the terminal', [header, clean(0), row]],
    ['a second document', [`${refused}\n`, refused]],
    ['another handle', [response.replace(HANDLE, 'AAAAAAAAAAAAAAAAAAAAAA')]],
    ['another handle in a terminal', [failed.replace(HANDLE, 'AAAAAAAAAAAAAAAAAAAAAA')]],
    ['no handle in a response', [response.replace(`"${HANDLE}"`, 'null')]],
  ])('calls %s malformed', async (_, pieces) => {
    expect((await run(pieces)).end).toEqual({
      kind: 'failure',
      failure: 'malformed',
      status: 200,
    });
  });

  it('tells a lost connection and an abort apart, and says nothing else', async () => {
    const lost = vi.fn(async () => Promise.reject(new TypeError('to /query: RETURN secret')));
    for (const [signal, failure] of [
      [new AbortController().signal, 'network'],
      [AbortSignal.abort(), 'aborted'],
    ] as const) {
      vi.stubGlobal('fetch', lost);
      const posted: FromWorker[] = [];
      const start = { type: 'start', runId: 1, queryHandle: HANDLE, body: '' } as const;
      await execute(start, signal, (message) => posted.push(message));
      expect(posted).toEqual([
        { type: 'end', runId: 1, end: { kind: 'failure', failure, status: null } },
      ]);
    }
  });
});
