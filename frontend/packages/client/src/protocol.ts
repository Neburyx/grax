/** What passes between a page and its worker, and every way a run can end. */
import type { Cell, ErrorResponse, StreamEnd, WireResponse } from '@grax/wire';

/** The longest record of a stream; its newline counts. */
export const MAX_RECORD = 1 << 20;
/** The most rows kept of one answer. */
export const MAX_ROWS = 10_000;
/** The most bytes of the header and row records kept of one streamed answer. */
export const MAX_BYTES = 50 * 1024 * 1024;

export type Failure =
  | 'network'
  | 'malformed'
  | 'too-large'
  | 'aborted'
  | 'stopped'
  | 'overdue'
  | 'closed'
  | 'worker'
  | 'sink';

export type Outcome =
  /** A header, rows and a terminal; or a terminal alone. Only its body says how it ended. */
  | { kind: 'stream' | 'terminal'; end: StreamEnd }
  /** `rowsDropped` counts the rows of a finished answer past `MAX_ROWS`. */
  | { kind: 'response'; response: WireResponse; rowsDropped: number }
  /**
   * A streamed answer stopped by the client at a limit; `rows` and `bytes` are what was kept, the
   * header's bytes included.
   */
  | { kind: 'cut'; limit: 'rows' | 'bytes'; rows: number; bytes: number }
  /** An error document: the statement did not run, or its answer could not be written. */
  | { kind: 'refused'; error: ErrorResponse }
  /**
   * Another wire version, and where that was learned. From an `answer` that could not be read
   * nothing is known of the statement. A `refusal` is the server's error document saying that it
   * does not read ours: the statement did not run. A `terminal` says the same at the end of a
   * stream, and what was read of it is kept.
   */
  | ({ kind: 'version-mismatch' } & (
      | { source: 'answer' | 'refusal' }
      | { source: 'terminal'; end: StreamEnd }
    ))
  /** `neverSent` is set by the page, when no request can have been made. */
  | { kind: 'failure'; failure: Failure; neverSent?: true };

/** The status is `null` when no answer came. */
export type RunEnd = Outcome & { status: number | null };

/** What is known once nothing of a run is outstanding. */
export interface Released {
  /** The server answered the run's cancel request in another wire version. */
  cancel?: 'version-mismatch';
}

export type ToWorker =
  /** With `deadlineMs`, the one in the body, the worker gives up 5 s after it. */
  | { type: 'start'; runId: number; queryHandle: string; body: string; deadlineMs?: number }
  | { type: 'abort'; runId: number }
  /** `askedAt` is when Stop was asked, as `performance.timeOrigin + performance.now()`. */
  | { type: 'stop'; runId: number; askedAt: number };

/**
 * Of each run: what arrives, one `end`, and then `released`, always the last. It says that the
 * run's requests have settled. Byte lengths are those of the lines, newline included.
 */
export type FromWorker = { runId: number } & (
  | { type: 'response'; status: number }
  | { type: 'header'; columns: string[]; bytes: number }
  | { type: 'rows'; rows: Cell[][]; bytes: number[] }
  | { type: 'end'; end: RunEnd }
  | ({ type: 'released' } & Released)
);
