/** What passes between a page and its worker, and every way a run can end. */
import type { Cell, ErrorResponse, StreamEnd, WireResponse } from '@grax/wire';

export type Failure =
  'network' | 'malformed' | 'too-large' | 'aborted' | 'closed' | 'worker' | 'sink';

export type Outcome =
  /** A header, rows and a terminal; or a terminal alone. Only its body says how it ended. */
  | { kind: 'stream' | 'terminal'; end: StreamEnd }
  | { kind: 'response'; response: WireResponse }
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

export type ToWorker =
  | { type: 'start'; runId: number; queryHandle: string; body: string }
  | { type: 'abort'; runId: number };

/** Nothing follows `end`. Byte lengths are those of the lines, newline included. */
export type FromWorker = { runId: number } & (
  | { type: 'response'; status: number }
  | { type: 'header'; columns: string[]; bytes: number }
  | { type: 'rows'; rows: Cell[][]; bytes: number[] }
  | { type: 'end'; end: RunEnd }
);
