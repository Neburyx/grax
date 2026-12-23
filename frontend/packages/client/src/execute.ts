/** One run, as the worker carries it out: the request, and the answer read by its shape. */
import {
  type Cell,
  createStreamFold,
  decodeErrorResponse,
  decodeRecord,
  decodeResponse,
  WireError,
} from '@grax/wire';
import { createSplitter, type Line } from './lines.ts';
import type { FromWorker, Outcome, ToWorker } from './protocol.ts';

/** The longest record of a stream, and the longest answer in one line; newlines count. */
export const MAX_RECORD = 1 << 20;
export const MAX_ANSWER = 10 << 20;
/** Rows are posted once their lines reach this, and at the end of every piece. */
export const BATCH = 1 << 19;

const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

function textOf(bytes: Uint8Array): string {
  try {
    return decoder.decode(bytes);
  } catch {
    throw new WireError('syntax');
  }
}

/** What the first line says the body is. Each line is then decoded strictly. */
function shapeOf(line: string): 'stream' | 'terminal' | 'error' | 'response' {
  let top: unknown;
  try {
    top = JSON.parse(line);
  } catch {
    throw new WireError('syntax');
  }
  if (typeof top !== 'object' || top === null) throw new WireError('invalid-member');
  const { kind } = top as { kind?: unknown };
  if (kind === 'terminal') return 'terminal';
  // Any other `kind` is read as a document, whose version is judged before all else about it.
  if (kind === 'header' || kind === 'row') return 'stream';
  return Object.hasOwn(top, 'code') ? 'error' : 'response';
}

/** How a run ends that could not be read to its end. */
function failed(error: unknown, aborted: boolean): Outcome {
  if (aborted) return { kind: 'failure', failure: 'aborted' };
  if (!(error instanceof WireError)) return { kind: 'failure', failure: 'network' };
  if (error.kind === 'version-mismatch') return { kind: 'version-mismatch', source: 'answer' };
  return { kind: 'failure', failure: error.kind === 'too-large' ? 'too-large' : 'malformed' };
}

/** A turn of the event loop, in which an abort can arrive. */
const turn = () => new Promise((done) => setTimeout(done));

async function read(
  body: ReadableStream<Uint8Array>,
  runId: number,
  queryHandle: string,
  signal: AbortSignal,
  post: (message: FromWorker) => void,
): Promise<Outcome> {
  const fold = createStreamFold();
  let shape: ReturnType<typeof shapeOf> | undefined;
  let whole: Outcome | undefined;
  let done = false;
  // The shape is not known before the first line ends, so that one gets the larger bound.
  const split = createSplitter(() => (done ? 0 : shape ? MAX_RECORD : MAX_ANSWER));
  let rows: Cell[][] = [];
  let bytes: number[] = [];
  let batched = 0;
  const flush = () => {
    if (rows.length === 0) return;
    post({ type: 'rows', runId, rows, bytes });
    rows = [];
    bytes = [];
    batched = 0;
  };
  /** An answer is to the request that was sent. */
  const echoed = (handle: string | null) => {
    // The server names it in every response and terminal; only an error document has none.
    if (handle !== queryHandle) throw new WireError('invalid-member');
  };

  const take = (line: Line) => {
    const text = textOf(line.bytes);
    if (!shape) {
      shape = shapeOf(text);
      if (shape === 'stream' && line.length > MAX_RECORD) throw new WireError('too-large');
    }
    if (shape === 'error') {
      const error = decodeErrorResponse(text);
      // The server's word that it does not read our version.
      whole =
        error.code === 'UNSUPPORTED_VERSION'
          ? { kind: 'version-mismatch', source: 'refusal' }
          : { kind: 'refused', error };
      done = true;
    } else if (shape === 'response') {
      const response = decodeResponse(text);
      echoed(response.handle);
      whole = { kind: 'response', response };
      done = true;
    } else {
      // A record without its newline is a body that was cut.
      if (!line.ended) throw new WireError('syntax');
      const record = decodeRecord(text);
      fold.push(record);
      if (record.kind === 'header') {
        post({ type: 'header', runId, columns: record.columns, bytes: line.length });
      } else if (record.kind === 'row') {
        rows.push(record.values);
        bytes.push(line.length);
        batched += line.length;
      } else {
        echoed(record.handle);
        done = true;
      }
    }
  };

  const reader = body.getReader();
  try {
    for (;;) {
      const piece = await reader.read();
      if (piece.done) break;
      for (const line of split.push(piece.value)) {
        take(line);
        if (batched >= BATCH) {
          flush();
          await turn();
          signal.throwIfAborted();
        }
      }
      flush();
    }
    const last = split.end();
    if (last) take(last);
  } finally {
    // What is not read any more is left to the caller, which cancels the request.
    reader.releaseLock();
    // Rows that came before a failure are passed on, however the bytes were cut.
    flush();
  }
  if (whole) return whole;
  const end = fold.end();
  if (end.body.kind === 'error' && end.body.code === 'UNSUPPORTED_VERSION') {
    return { kind: 'version-mismatch', source: 'terminal', end };
  }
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
    outcome = await read(response.body, runId, queryHandle, signal, post);
  } catch (error) {
    // Whatever was still coming is not wanted.
    stop.abort();
    outcome = failed(error, signal.aborted);
  }
  post({ type: 'end', runId, end: { ...outcome, status } });
}
