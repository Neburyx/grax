/** The page's side: it starts runs, hands their rows to the caller and settles each once. */
import {
  type Cell,
  ERROR_CODES,
  encodeRequest,
  type StatementMode,
  type StreamEnd,
  TERMINAL_REASONS,
  WireError,
  type WireResponse,
} from '@grax/wire';
import { newQueryHandle } from './handle.ts';
import { classify, type Verdict } from './outcome.ts';
import {
  type Failure,
  type FromWorker,
  MAX_BYTES,
  MAX_RECORD,
  MAX_ROWS,
  type Released,
  type RunEnd,
  type ToWorker,
} from './protocol.ts';

/**
 * The caller owns the rows: nothing here keeps them. Both functions must have finished their work
 * when they return: a promise one returns is not waited for, and what it rejects with is not caught.
 * So neither may be `async`, though the type cannot say so.
 */
export interface Sink {
  header(columns: string[], bytes: number): void;
  rows(rows: Cell[][], bytesPerRow: number[]): void;
}

export interface Run {
  id: number;
  queryHandle: string;
  mode: StatementMode;
  /**
   * The deadline sent, in whole milliseconds; a read is sent none. A run that has one and is still
   * open 5 s after it, with no whole answer, ends with the failure `overdue`, of state `unknown`.
   */
  deadlineMs?: number;
  /** How the run ended. It may still have a request outstanding. */
  done: Promise<RunResult>;
  /** Nothing of the run is outstanding any more, or its worker is ended. */
  released: Promise<Released>;
  /**
   * Asks the server to cancel the statement and gives its answer 2 s to say how it ended; a run
   * still open after that ends with the failure `stopped`, of state `stopped` for a read and `unknown`
   * otherwise. Nothing is settled or dropped by the call, and rows still come. Once `done` has
   * settled it does nothing.
   */
  stop(): void;
  /** Settles `done` at once. `released` follows when the request is gone. */
  close(): void;
}

/** `start` took nothing of its input and sent nothing: too many runs are not released. */
export class RunRefused extends Error {
  override readonly name = 'RunRefused';
  readonly reason = 'too-many-runs';
  constructor() {
    super('run refused: too-many-runs');
  }
}

/** How a run ended, and what that means for the statement. */
export type RunResult = RunEnd & Verdict;

/**
 * What is needed of a `Worker`, and one has to behave as a `Worker` does:
 * - `terminate()` ends it at once and does not throw, and nothing is delivered after that;
 * - messages are delivered later, on their own turn, never from inside `postMessage` or `terminate`;
 * - its members are plain and never call back into the client, and so is the data of its messages.
 */
export interface WorkerPort {
  /** If it throws, the message must not have been queued: the run is then told as never sent. */
  postMessage(message: ToWorker): void;
  terminate(): void;
  onmessage: ((event: { data: FromWorker }) => void) | null;
  onerror: ((event?: { preventDefault?(): void }) => void) | null;
  onmessageerror: (() => void) | null;
}

const startWorker = (): WorkerPort =>
  new Worker(new URL('./worker.ts', import.meta.url), { type: 'module' }) as unknown as WorkerPort;

/** The most runs of one tab that are not released, over every client of it. */
const MAX_RUNS = 3;
/** The runs that are not released, and those that `start` is still making. */
let held = 0;

/** A run that is not released. */
interface Live {
  /** Both are let go when `done` settles: nothing more is given to the caller. */
  sink: Sink | undefined;
  settle: ((end: RunResult) => void) | undefined;
  release(released: Released): void;
  /** Whether the worker's `end` has come. Only `released` follows it. */
  ended: boolean;
  /** Whether the worker was told to stop the run. */
  stopping: boolean;
  /** Whether that `end` was a cut. Only such a run, or one told to stop, sends a cancel. */
  cut: boolean;
  status: number | null;
  /** The one sent, if one was. */
  deadlineMs?: number;
  /** Set by the header. */
  width?: number;
  delivered: number;
  /** Of the header and the rows delivered. */
  bytes: number;
  mode: StatementMode;
}

/** A code or a reason that the outcome table has a row for. */
const listed = (list: readonly string[], name: unknown) => list.includes(name as string);

/** Whether what a stream or a lone terminal ended with fits what this run has been sent. */
function ends(run: Live, { body, delivered, lone }: StreamEnd): boolean {
  // Itself a boolean: the outcome of a run turns on it.
  if (run.status === null || lone !== (run.width === undefined)) return false;
  if (delivered !== run.delivered) return false;
  // What says how it ended is there to be said.
  if (body.kind === 'error') return listed(ERROR_CODES, body.code);
  const known =
    (body.kind === 'reason' && listed(TERMINAL_REASONS, body.reason)) ||
    (body.kind === 'clean' && !lone);
  return known && body.rowsReturned === BigInt(delivered);
}

/** A record is never longer than this, so a header or a row that says so was not read. */
const recordSize = (bytes: unknown) =>
  Number.isSafeInteger(bytes) && (bytes as number) > 0 && (bytes as number) <= MAX_RECORD;

const rowCut = (rows: number) => rows === MAX_ROWS;
/** Rows are judged first; and short of this, no record could pass the limit. */
const byteCut = (rows: number, bytes: number) => rows < MAX_ROWS && bytes + MAX_RECORD > MAX_BYTES;

/** A table keeps no more than may be kept, and drops rows only when it keeps that many. */
function tableFits(rows: unknown, dropped: number): boolean {
  if (!Array.isArray(rows) || rows.length > MAX_ROWS) return false;
  if (!Number.isSafeInteger(rows.length + dropped)) return false;
  return dropped === 0 || rows.length === MAX_ROWS;
}

function responseFits({ body }: WireResponse, dropped: number): boolean {
  if (!Number.isSafeInteger(dropped) || dropped < 0) return false;
  switch (body.kind) {
    case 'rows':
    case 'write':
      return tableFits(body.rows, dropped);
    case 'ddl':
    case 'plan':
    case 'committed':
      return dropped === 0 && !('rows' in body);
    default:
      return false;
  }
}

/** Whether an end fits what this run has been sent. The answer itself was decoded in the worker. */
function fits(run: Live, end: RunEnd): boolean {
  if (end.status !== run.status) return false;
  // These are the page's to say. One from the worker would pass for the page's own.
  if ('state' in end || 'text' in end || 'neverSent' in end) return false;
  const headed = run.width !== undefined;
  const answered = run.status !== null && !headed;
  switch (end.kind) {
    case 'stream':
    case 'terminal':
      return (end.kind === 'terminal') === end.end.lone && ends(run, end.end);
    case 'response':
      return answered && responseFits(end.response, end.rowsDropped);
    case 'cut':
      if (!headed || end.rows !== run.delivered || end.bytes !== run.bytes) return false;
      if (end.limit === 'rows') return rowCut(end.rows);
      return end.limit === 'bytes' && byteCut(end.rows, end.bytes);
    case 'refused':
      return answered && listed(ERROR_CODES, end.error.code);
    case 'version-mismatch':
      // A later record of a stream can be in another version; an error document is a whole body.
      if (end.source === 'answer') return run.status !== null;
      if (end.source === 'refusal') return answered;
      if (end.source !== 'terminal') return false;
      return (
        end.end.body.kind === 'error' &&
        end.end.body.code === 'UNSUPPORTED_VERSION' &&
        ends(run, end.end)
      );
    case 'failure':
      if (end.failure === 'stopped') return run.stopping;
      if (end.failure === 'overdue') return run.deadlineMs !== undefined;
      return ['network', 'malformed', 'too-large', 'aborted'].includes(end.failure);
    default:
      return false;
  }
}

/** A real list, holes included, of which every item passes. */
const listOf = (value: unknown, item: (each: unknown) => boolean) =>
  Array.isArray(value) && Array.from(value).every(item);

/** Gives the sink its header or rows, if it is still the run's. What it throws is the caller's. */
function deliver(run: Live, data: FromWorker) {
  const { sink } = run;
  if (!sink || (data.type !== 'header' && data.type !== 'rows')) return;
  const take = data.type === 'header' ? sink.header : sink.rows;
  // Reading it may have run code that closed the run.
  if (!run.sink) return;
  const given = data.type === 'header' ? [data.columns, data.bytes] : [data.rows, data.bytes];
  Reflect.apply(take, sink, given);
}

/** A release says of a cancel only that it was answered in another version, and only if one went. */
const releaseFits = (run: Live, data: object) =>
  !('cancel' in data) || ((run.cut || run.stopping) && data.cancel === 'version-mismatch');

/**
 * Whether a message may come now; it also moves the run on. Cells, and what the documents in an end
 * hold, were decoded strictly in the worker and are not decoded again.
 */
function accepts(run: Live, data: FromWorker): boolean {
  if (data.type === 'released') return run.ended && releaseFits(run, data);
  if (run.ended) return false;
  switch (data.type) {
    case 'response': {
      const { status } = data;
      if (run.status !== null || !Number.isInteger(status) || status < 100 || status > 599) {
        return false;
      }
      run.status = status;
      return true;
    }
    case 'header':
      if (run.status === null || run.width !== undefined || !recordSize(data.bytes)) return false;
      if (!listOf(data.columns, (name) => typeof name === 'string')) return false;
      run.width = data.columns.length;
      run.bytes = data.bytes;
      return true;
    case 'rows': {
      if (run.width === undefined) return false;
      const fitting = (row: unknown) => Array.isArray(row) && row.length === run.width;
      if (!listOf(data.rows, fitting) || !listOf(data.bytes, recordSize)) return false;
      // The worker posts no empty batch.
      if (data.rows.length === 0 || data.rows.length !== data.bytes.length) return false;
      run.delivered += data.rows.length;
      for (const bytes of data.bytes) run.bytes += bytes;
      // Judged before the caller gets them.
      return run.delivered <= MAX_ROWS && run.bytes <= MAX_BYTES;
    }
    case 'end':
      run.ended = fits(run, data.end);
      run.cut = run.ended && data.end.kind === 'cut';
      return run.ended;
    default:
      return false;
  }
}

/** The deadline sent where none is asked for, and the least that may be asked for. */
export const DEFAULT_DEADLINE_MS = 20_000;
/** The server's own maximum. */
const MAX_DEADLINE = 300_000;

/** The deadline to send; a read takes none, and every other mode has one. */
function deadlineOf(mode: StatementMode, asked: unknown): number | undefined {
  if (mode === 'read') {
    if (asked === undefined) return;
  } else {
    const sent = asked === undefined ? DEFAULT_DEADLINE_MS : (asked as number);
    if (Number.isInteger(sent) && sent >= DEFAULT_DEADLINE_MS && sent <= MAX_DEADLINE) return sent;
  }
  throw new WireError('invalid-member');
}

export function createClient(spawn = startWorker) {
  const live = new Map<number, Live>();
  let runs = 0;
  let dead: Failure | undefined;
  let worker: WorkerPort | undefined;

  /** Settles `done`, if it is pending. */
  const finish = (run: Live, end: RunEnd) => {
    run.settle?.({ ...end, ...classify(run.mode, end) });
    run.settle = run.sink = undefined;
  };
  const fail = (run: Live, failure: Failure, neverSent?: true) => {
    const { status } = run;
    finish(run, { kind: 'failure', failure, status, ...(neverSent && { neverSent }) });
  };
  /** Once for each run: its entry is gone with it, and only here is its place given up. */
  const releaseRun = (id: number, released: Released = {}) => {
    const run = live.get(id);
    if (!run) return;
    live.delete(id);
    held--;
    run.release(released);
  };
  /** The end of the client: once, and with what ended it first. */
  const shut = (failure: Failure) => {
    if (dead) return;
    dead = failure;
    // Ended before any release: a run is not released while its worker may still hold a request.
    worker?.terminate();
    for (const [id, run] of [...live]) {
      fail(run, failure);
      releaseRun(id);
    }
  };
  const send = (message: ToWorker) => {
    try {
      worker?.postMessage(message);
    } catch {
      const run = live.get(message.runId);
      if (run && message.type === 'start') fail(run, 'worker', true);
      shut('worker');
    }
  };
  const abort = (id: number, failure: Failure) => {
    const run = live.get(id);
    if (!run) return;
    // Settled first: the run is over whether or not the worker can be told.
    fail(run, failure);
    // Also when `done` has settled already: a request may still be outstanding.
    send({ type: 'abort', runId: id });
  };
  const stop = (id: number) => {
    const run = live.get(id);
    // Only while `done` is pending, and once.
    if (!run?.settle || run.stopping) return;
    run.stopping = true;
    // The worker's clock starts elsewhere: the sum is the same moment to both.
    send({ type: 'stop', runId: id, askedAt: performance.timeOrigin + performance.now() });
  };
  const broken = (event?: { preventDefault?(): void }) => {
    // Unprevented, the browser writes the error's own text to the console.
    event?.preventDefault?.();
    shut('worker');
  };

  try {
    worker = spawn();
    worker.onerror = broken;
    worker.onmessageerror = () => broken();
    worker.onmessage = ({ data }) => {
      let run: Live | undefined;
      try {
        run = live.get(data.runId);
        // A run that has ended may still have messages on their way; no other number is one.
        const { runId } = data;
        if (!run && Number.isSafeInteger(runId) && runId >= 1 && runId <= runs) return;
        if (!run || !accepts(run, data)) return broken();
      } catch {
        return broken();
      }
      if (data.type === 'released') {
        const { cancel } = data;
        return releaseRun(data.runId, cancel ? { cancel } : {});
      }
      if (data.type === 'end') return finish(run, data.end);
      try {
        deliver(run, data);
      } catch {
        // Rows that the caller could not take must not end in a complete result. A sink that
        // closed the run before it threw has nothing left to end.
        if (run.settle) abort(data.runId, 'sink');
      }
    };
  } catch {
    dead = 'worker';
  }

  type Input = {
    statement: string;
    mode: StatementMode;
    params?: Map<string, Cell>;
    /** For a mode other than read: 20,000 to 300,000, and 20,000 if absent. */
    deadlineMs?: number;
  };
  /** What is sent for this input. */
  const request = (input: Input) => {
    // Each is read once: what is sent is what the run says of itself. What reading it throws
    // goes no further, as with everything else the input holds.
    let taken: Input;
    try {
      const { statement, mode, params, deadlineMs } = input;
      taken = { statement, mode, params, deadlineMs };
    } catch {
      throw new WireError('invalid-member');
    }
    const { statement, mode, params } = taken;
    const deadlineMs = deadlineOf(mode, taken.deadlineMs);
    // Drawn here for every run and never taken from the caller, so none is used twice.
    const queryHandle = newQueryHandle();
    const requestedDeadline = deadlineMs === undefined ? null : { timeoutMs: BigInt(deadlineMs) };
    const body = encodeRequest({ queryHandle, statement, mode, params, requestedDeadline });
    return { queryHandle, mode, body, deadlineMs };
  };

  return {
    /**
     * Throws `RunRefused` while three runs of the tab are not released, and `WireError` for input
     * that makes no request. Either way nothing is sent.
     */
    start(input: Input, sink: Sink): Run {
      if (held >= MAX_RUNS) throw new RunRefused();
      // Taken before the input is read: reading it can call `start` again.
      held++;
      let made: ReturnType<typeof request>;
      try {
        made = request(input);
      } catch (error) {
        held--;
        throw error;
      }
      const { queryHandle, mode, body, deadlineMs } = made;
      const timed = deadlineMs === undefined ? {} : { deadlineMs };
      const id = ++runs;
      // Neither is ever rejected. Both resolvers are set as the promises are made.
      let settle: Live['settle'];
      let release!: Live['release'];
      const done = new Promise<RunResult>((resolve) => {
        settle = resolve;
      });
      const released = new Promise<Released>((resolve) => {
        release = resolve;
      });
      const run = {
        sink,
        settle,
        release,
        mode,
        ...timed,
        ended: false,
        stopping: false,
        cut: false,
        status: null,
        delivered: 0,
        bytes: 0,
      };
      live.set(id, run);
      if (dead) {
        fail(run, dead, true);
        releaseRun(id);
      } else send({ type: 'start', runId: id, queryHandle, body, ...timed });
      const close = () => abort(id, 'aborted');
      return { id, queryHandle, mode, ...timed, done, released, stop: () => stop(id), close };
    },
    close: () => shut('closed'),
  };
}
