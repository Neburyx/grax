/** One run, as the worker carries it out: the request, and the answer read by its shape. */
import {
  type AnswerShape,
  type Cell,
  createStreamFold,
  decodeErrorResponse,
  decodeRecord,
  decodeResponse,
  probeShape,
  WireError,
} from '@grax/wire';
import { cancel } from './cancel.ts';
import { createSplitter, type Line } from './lines.ts';
import {
  type FromWorker,
  MAX_BYTES,
  MAX_RECORD,
  MAX_ROWS,
  type Outcome,
  type ToWorker,
} from './protocol.ts';

/** The longest answer in one line; its newline counts. */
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

/** How a run ends that could not be read to its end. */
function failed(error: unknown, aborted: boolean): Outcome {
  if (aborted) return { kind: 'failure', failure: 'aborted' };
  if (!(error instanceof WireError)) return { kind: 'failure', failure: 'network' };
  if (error.kind === 'version-mismatch') return { kind: 'version-mismatch', source: 'answer' };
  return { kind: 'failure', failure: error.kind === 'too-large' ? 'too-large' : 'malformed' };
}

/** A cancel request is broken off this long after its statement's request is over. */
const CANCEL_BOUND = 1_000;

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
  let shape: AnswerShape | undefined;
  let whole: Outcome | undefined;
  let done = false;
  // The shape is not known before the first line ends, so that one gets the larger bound.
  const split = createSplitter(() => (done ? 0 : shape ? MAX_RECORD : MAX_ANSWER));
  let rows: Cell[][] = [];
  let bytes: number[] = [];
  let batched = 0;
  // Of the header and the rows that are kept.
  let keptRows = 0;
  let keptBytes = 0;
  let cut: Outcome | undefined;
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
      // One more reading of the first line, which for an answer in one line is all of it.
      shape = probeShape(text);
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
      let rowsDropped = 0;
      if ('rows' in response.body) {
        rowsDropped = response.body.rows.splice(MAX_ROWS).length;
      }
      whole = { kind: 'response', response, rowsDropped };
      done = true;
    } else {
      // A record without its newline is a body that was cut.
      if (!line.ended) throw new WireError('syntax');
      const record = decodeRecord(text);
      fold.push(record);
      if (record.kind === 'header') {
        keptBytes = line.length;
        post({ type: 'header', runId, columns: record.columns, bytes: line.length });
      } else if (record.kind === 'row') {
        // Judged only now, so that a bad row past a limit is a failure and not a cut.
        const full = keptRows + 1 > MAX_ROWS;
        if (full || keptBytes + line.length > MAX_BYTES) {
          const limit = full ? 'rows' : 'bytes';
          cut = { kind: 'cut', limit, rows: keptRows, bytes: keptBytes };
          return;
        }
        keptRows++;
        keptBytes += line.length;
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
        // Nothing after the row that passed a limit is read.
        if (cut) return cut;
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

/**
 * Posts what arrives, one `end` and then `released`. An end holds a decoded answer or the server's
 * error; the end of a failure holds nothing of the statement or of the answer. A cut also asks the
 * server to cancel: `end` does not wait for that, `released` does.
 */
export async function execute(
  { runId, queryHandle, body }: Extract<ToWorker, { type: 'start' }>,
  signal: AbortSignal,
  post: (message: FromWorker) => void,
): Promise<void> {
  let status: number | null = null;
  let outcome: Outcome;
  const stop = new AbortController();
  const bound = new AbortController();
  let cancelling: ReturnType<typeof cancel> | undefined;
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
    if (outcome.kind === 'cut') {
      // The rest of the answer is not wanted.
      stop.abort();
      // Not tied to that abort: it may go out on the connection the abort frees. An aborted run
      // sends none.
      if (!signal.aborted) {
        cancelling = cancel(queryHandle, AbortSignal.any([signal, bound.signal]));
      }
    }
  } catch (error) {
    // Whatever was still coming is not wanted.
    stop.abort();
    outcome = failed(error, signal.aborted);
  }
  // The statement's request is over: from here a cancel can change nothing.
  const timer = cancelling && setTimeout(() => bound.abort(), CANCEL_BOUND);
  post({ type: 'end', runId, end: { ...outcome, status } });
  let told: Awaited<typeof cancelling>;
  try {
    told = await cancelling;
  } finally {
    clearTimeout(timer);
  }
  // The statement's fetch and reads, and the cancel's, have all settled.
  post({ type: 'released', runId, ...(told && { cancel: told }) });
}
