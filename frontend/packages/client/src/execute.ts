/** One run, as the worker carries it out: the request, and the answer read by its shape. */
import {
  type Cell,
  createStreamFold,
  decodeErrorResponse,
  decodeRecord,
  decodeResponse,
  WireError,
} from '@grax/wire';
import type { FromWorker, Outcome, ToWorker } from './protocol.ts';

type Line = { text: string; bytes: number; ended: boolean };

function textOf(parts: Uint8Array[]): { text: string; bytes: number } {
  const whole = new Uint8Array(parts.reduce((sum, part) => sum + part.length, 0));
  let at = 0;
  for (const part of parts) {
    whole.set(part, at);
    at += part.length;
  }
  try {
    const text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(whole);
    return { text, bytes: whole.length };
  } catch {
    throw new WireError('syntax');
  }
}

/** The lines of each piece that arrives; only the last one of a body may lack its newline. */
async function* linesOf(body: ReadableStream<Uint8Array>): AsyncGenerator<Line[]> {
  const reader = body.getReader();
  let pending: Uint8Array[] = [];
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    const lines: Line[] = [];
    let from = 0;
    for (let at = value.indexOf(10); at >= 0; at = value.indexOf(10, from)) {
      const { text, bytes } = textOf([...pending, value.subarray(from, at)]);
      lines.push({ text, bytes: bytes + 1, ended: true });
      pending = [];
      from = at + 1;
    }
    if (from < value.length) pending.push(value.subarray(from));
    yield lines;
  }
  if (pending.length > 0) yield [{ ...textOf(pending), ended: false }];
}

/** Which of the three shapes a body is, by its first line. Each is then decoded strictly. */
function shapeOf(line: string): 'record' | 'error' | 'response' {
  let top: unknown;
  try {
    top = JSON.parse(line);
  } catch {
    throw new WireError('syntax');
  }
  if (typeof top !== 'object' || top === null) throw new WireError('invalid-member');
  if (Object.hasOwn(top, 'kind')) return 'record';
  return Object.hasOwn(top, 'code') ? 'error' : 'response';
}

async function read(
  body: ReadableStream<Uint8Array>,
  runId: number,
  queryHandle: string,
  post: (message: FromWorker) => void,
): Promise<Outcome> {
  const fold = createStreamFold();
  let shape: ReturnType<typeof shapeOf> | undefined;
  let whole: Outcome | undefined;
  /** An answer is to the request that was sent. */
  const echoed = (handle: string | null) => {
    // The server names it in every response and terminal; only an error document has none.
    if (handle !== queryHandle) throw new WireError('invalid-member');
  };

  for await (const lines of linesOf(body)) {
    const rows: Cell[][] = [];
    const bytes: number[] = [];
    for (const line of lines) {
      if (whole) throw new WireError('trailing-record');
      shape ??= shapeOf(line.text);
      if (shape === 'error') {
        whole = { kind: 'refused', error: decodeErrorResponse(line.text) };
      } else if (shape === 'response') {
        const response = decodeResponse(line.text);
        echoed(response.handle);
        whole = { kind: 'response', response };
      } else {
        // A record without its newline is a body that was cut.
        if (!line.ended) throw new WireError('syntax');
        const record = decodeRecord(line.text);
        fold.push(record);
        if (record.kind === 'header') {
          post({ type: 'header', runId, columns: record.columns, bytes: line.bytes });
        } else if (record.kind === 'row') {
          rows.push(record.values);
          bytes.push(line.bytes);
        } else {
          echoed(record.handle);
        }
      }
    }
    if (rows.length > 0) post({ type: 'rows', runId, rows, bytes });
  }
  if (whole) return whole;
  const end = fold.end();
  return { kind: end.lone ? 'terminal' : 'stream', end };
}

/** Posts what arrives and then one `end`. Nothing of the statement or the answer is in an end. */
export async function execute(
  { runId, queryHandle, body }: Extract<ToWorker, { type: 'start' }>,
  signal: AbortSignal,
  post: (message: FromWorker) => void,
): Promise<void> {
  let status: number | null = null;
  let outcome: Outcome;
  const stop = new AbortController();
  try {
    const response = await fetch('/query', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/x-ndjson' },
      body,
      cache: 'no-store',
      redirect: 'error',
      signal: AbortSignal.any([signal, stop.signal]),
    });
    status = response.status;
    post({ type: 'response', runId, status });
    if (!response.body) throw new WireError('syntax');
    outcome = await read(response.body, runId, queryHandle, post);
  } catch (error) {
    // Whatever was still coming is not wanted.
    stop.abort();
    const failure = signal.aborted
      ? 'aborted'
      : error instanceof WireError
        ? 'malformed'
        : 'network';
    outcome = { kind: 'failure', failure };
  }
  post({ type: 'end', runId, end: { ...outcome, status } });
}
