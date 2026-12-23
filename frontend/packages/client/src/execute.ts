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

/** How long after Stop was asked the statement may still end by itself. */
const STOP_WAIT = 2_000;

/** How long after its deadline a statement that has one is given up on. */
const DROP_MARGIN = 5_000;

/** A turn of the event loop, in which an abort can arrive. */
const turn = () => new Promise((done) => setTimeout(done));

async function read(
  body: ReadableStream<Uint8Array>,
  runId: number,
  queryHandle: string,
  signal: AbortSignal,
  /** Throws once Stop or the drop has ended the statement. */
  check: () => void,
  /** Records how the run ends; what was recorded first is returned. */
  conclude: (found: Outcome) => Outcome,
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
      // Passing on what the last piece held takes time, and a read may wait long.
      check();
      const piece = await reader.read();
      check();
      if (piece.done) break;
      for (const line of split.push(piece.value)) {
        check();
        take(line);
        // Nothing after the row that passed a limit is read.
        if (cut) return conclude(cut);
        if (batched >= BATCH) {
          flush();
          await turn();
          signal.throwIfAborted();
        }
      }
      flush();
    }
    const last = split.end();
    if (last) {
      check();
      take(last);
    }
    if (whole) return conclude(whole);
    const end = fold.end();
    if (end.body.kind === 'error' && end.body.code === 'UNSUPPORTED_VERSION') {
      return conclude({ kind: 'version-mismatch', source: 'terminal', end });
    }
    return conclude({ kind: end.lone ? 'terminal' : 'stream', end });
  } catch (error) {
    conclude(failed(error, signal.aborted));
    throw error;
  } finally {
    // Whatever was found is recorded by now: passing on the last rows takes time.
    // What is not read any more is left to the caller, which cancels the request.
    reader.releaseLock();
    // Rows that came before a failure are passed on, however the bytes were cut.
    flush();
  }
}

/**
 * Posts what arrives, one `end` and then `released`. An end holds a decoded answer or the server's
 * error; the end of a failure holds nothing of the statement or of the answer. A cut, or `stop`,
 * asks the server once to cancel: `end` does not wait for that, `released` does. `hand` is given
 * the run's `stop` before anything is awaited. A run with `deadlineMs` ends as `overdue` 5 s after
 * it, counted from the `fetch`, and sends no cancel for that.
 */
export async function execute(
  { runId, queryHandle, body, deadlineMs }: Extract<ToWorker, { type: 'start' }>,
  signal: AbortSignal,
  post: (message: FromWorker) => void,
  hand?: (stop: (askedAt: number) => void) => void,
): Promise<void> {
  let status: number | null = null;
  let outcome: Outcome;
  /** Ends the statement's request and nothing else: the cancel outlives it. */
  const statement = new AbortController();
  const bound = new AbortController();
  let cancelling: ReturnType<typeof cancel> | undefined;
  /** Whether the statement's request is not over. */
  let open = true;
  // The two instants, on this worker's `performance.now()`, at which the statement is given up.
  /** When Stop's wait ends; unset until Stop is asked. */
  let stopAt: number | undefined;
  /** When the drop is due; unset for a statement with no deadline. */
  let dropAt: number | undefined;
  /** The latest of the two whose timer has fired. */
  let reached = 0;
  let stopTimer: ReturnType<typeof setTimeout> | undefined;
  let dropTimer: ReturnType<typeof setTimeout> | undefined;
  let verdict: Outcome | undefined;
  /** The one place a verdict is written: the first one stands. */
  const write = (found: Outcome) => (verdict ??= found);
  /** Gives the statement up if an instant has passed and the run is not abandoned. */
  const expire = () => {
    if (signal.aborted) return;
    // A timer that fired is believed: a host may fire one a little early, and nothing would arm
    // another.
    const now = Math.max(performance.now(), reached);
    const stop = stopAt !== undefined && stopAt <= now ? stopAt : undefined;
    const drop = dropAt !== undefined && dropAt <= now ? dropAt : undefined;
    if (stop === undefined && drop === undefined) return;
    // The earlier of the two, and Stop when they are one.
    const stopped = stop !== undefined && (drop === undefined || stop <= drop);
    write({ kind: 'failure', failure: stopped ? 'stopped' : 'overdue' });
    statement.abort();
  };
  const arm = (at: number, wait: number) =>
    setTimeout(() => {
      reached = Math.max(reached, at);
      expire();
    }, wait);
  /** Before anything that has come is looked at. */
  const check = () => {
    if (stopAt === undefined && dropAt === undefined) return;
    expire();
    statement.signal.throwIfAborted();
  };
  /** An answer, a cut or a failure is accepted only if the wait is not over by then. */
  const conclude = (found: Outcome) => {
    expire();
    return write(found);
  };
  /** One for each run. Not tied to the statement's abort, and it never rejects. */
  const sendCancel = () => {
    cancelling ??= cancel(queryHandle, AbortSignal.any([signal, bound.signal]));
  };
  hand?.((askedAt) => {
    if (!open || signal.aborted || stopAt !== undefined) return;
    const now = performance.now();
    // From when it was asked, and never longer than from here, whatever the page's clock says. It
    // cannot have been asked after it was heard, so this is also what the drop is weighed against.
    stopAt = Math.min(askedAt - performance.timeOrigin, now) + STOP_WAIT;
    // Judged once the instant is recorded, so that a Stop heard late is weighed against the drop.
    expire();
    // Rounded up: a timer must not end the statement ahead of the time. The sum and the
    // difference of fractions can come out just over the wait, hence the limit.
    if (!verdict) stopTimer = arm(stopAt, Math.min(Math.ceil(stopAt - now), STOP_WAIT));
    // The drop sends no cancel, and neither does a Stop that comes after it.
    else if (verdict.kind === 'failure' && verdict.failure === 'overdue') return;
    sendCancel();
  });
  try {
    if (deadlineMs !== undefined) {
      dropAt = performance.now() + deadlineMs + DROP_MARGIN;
      dropTimer = arm(dropAt, deadlineMs + DROP_MARGIN);
    }
    const response = await fetch('/query', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/x-ndjson' },
      body,
      cache: 'no-store',
      redirect: 'error',
      signal: AbortSignal.any([signal, statement.signal]),
    });
    check();
    status = response.status;
    post({ type: 'response', runId, status });
    if (!response.body) throw new WireError('syntax');
    outcome = await read(response.body, runId, queryHandle, signal, check, conclude, post);
    if (outcome.kind === 'cut') {
      // The rest of the answer is not wanted.
      statement.abort();
      // The cancel may go out on the connection that abort frees. An aborted run sends none.
      if (!signal.aborted) sendCancel();
    }
  } catch (error) {
    outcome = conclude(failed(error, signal.aborted));
    // Whatever was still coming is not wanted.
    statement.abort();
  } finally {
    open = false;
    clearTimeout(stopTimer);
    clearTimeout(dropTimer);
  }
  // The statement's request is over: from here a cancel can change nothing.
  const bounded = cancelling && setTimeout(() => bound.abort(), CANCEL_BOUND);
  post({ type: 'end', runId, end: { ...outcome, status } });
  let told: Awaited<typeof cancelling>;
  try {
    told = await cancelling;
  } finally {
    clearTimeout(bounded);
  }
  // The statement's fetch and reads, and the cancel's, have all settled.
  post({ type: 'released', runId, ...(told && { cancel: told }) });
}
