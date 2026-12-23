/** The page's side: it starts runs, hands their rows to the caller and settles each once. */
import {
  type Cell,
  ERROR_CODES,
  encodeRequest,
  type StatementMode,
  type StreamEnd,
  TERMINAL_REASONS,
  WireError,
} from '@grax/wire';
import { newQueryHandle } from './handle.ts';
import { classify, type Verdict } from './outcome.ts';
import type { Failure, FromWorker, RunEnd, ToWorker } from './protocol.ts';

/** The caller owns the rows: nothing here keeps them. */
export interface Sink {
  header(columns: string[], bytes: number): void;
  rows(rows: Cell[][], bytesPerRow: number[]): void;
}

export interface Run {
  id: number;
  queryHandle: string;
  mode: StatementMode;
  done: Promise<RunResult>;
  close(): void;
}

/** How a run ended, and what that means for the statement. */
export type RunResult = RunEnd & Verdict;

/** What is needed of a `Worker`. */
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

interface Live {
  sink: Sink;
  status: number | null;
  /** Set by the header. */
  width?: number;
  delivered: number;
  mode: StatementMode;
  settle(end: RunResult): void;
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
      return (
        answered && ['rows', 'write', 'ddl', 'plan', 'committed'].includes(end.response.body.kind)
      );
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
      return ['network', 'malformed', 'too-large', 'aborted'].includes(end.failure);
    default:
      return false;
  }
}

/** A real list, holes included, of which every item passes. */
const listOf = (value: unknown, item: (each: unknown) => boolean) =>
  Array.isArray(value) && Array.from(value).every(item);
const size = (bytes: unknown) => Number.isSafeInteger(bytes) && (bytes as number) > 0;

/**
 * Whether a message may come now; it also moves the run on. Cells, and what the documents in an end
 * hold, were decoded strictly in the worker and are not decoded again.
 */
function accepts(run: Live, data: FromWorker): boolean {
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
      if (run.status === null || run.width !== undefined || !size(data.bytes)) return false;
      if (!listOf(data.columns, (name) => typeof name === 'string')) return false;
      run.width = data.columns.length;
      return true;
    case 'rows': {
      if (run.width === undefined) return false;
      const fitting = (row: unknown) => Array.isArray(row) && row.length === run.width;
      if (!listOf(data.rows, fitting) || !listOf(data.bytes, size)) return false;
      // The worker posts no empty batch.
      if (data.rows.length === 0 || data.rows.length !== data.bytes.length) return false;
      run.delivered += data.rows.length;
      return true;
    }
    case 'end':
      return fits(run, data.end);
    default:
      return false;
  }
}

export function createClient(spawn = startWorker) {
  const live = new Map<number, Live>();
  let runs = 0;
  let dead: Failure | undefined;
  let worker: WorkerPort | undefined;

  const finish = (id: number, end: RunEnd) => {
    const run = live.get(id);
    run?.settle({ ...end, ...classify(run.mode, end) });
    live.delete(id);
  };
  const fail = (id: number, failure: Failure, neverSent?: true) => {
    const status = live.get(id)?.status ?? null;
    finish(id, { kind: 'failure', failure, status, ...(neverSent && { neverSent }) });
  };
  const shut = (failure: Failure) => {
    dead ??= failure;
    for (const id of [...live.keys()]) fail(id, failure);
    worker?.terminate();
  };
  const send = (message: ToWorker) => {
    try {
      worker?.postMessage(message);
    } catch {
      if (message.type === 'start') fail(message.runId, 'worker', true);
      shut('worker');
    }
  };
  const abort = (id: number, failure: Failure) => {
    if (!live.has(id)) return;
    // Settled first: the run is over whether or not the worker can be told.
    fail(id, failure);
    send({ type: 'abort', runId: id });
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
      if (data.type === 'end') return finish(data.runId, data.end);
      try {
        if (data.type === 'header') run.sink.header(data.columns, data.bytes);
        else if (data.type === 'rows') run.sink.rows(data.rows, data.bytes);
      } catch {
        // Rows that the caller could not take must not end in a complete result.
        abort(data.runId, 'sink');
      }
    };
  } catch {
    dead = 'worker';
  }

  return {
    /** Throws before anything is sent for input that makes no request. */
    start(
      input: { statement: string; mode: StatementMode; params?: Map<string, Cell> },
      sink: Sink,
    ): Run {
      // Drawn here for every run and never taken from the caller, so none is used twice.
      const queryHandle = newQueryHandle();
      // Each is read once: what is sent is what the run says of itself. What reading it throws
      // goes no further, as with everything else the input holds.
      let taken: typeof input;
      try {
        const { statement, mode, params } = input;
        taken = { statement, mode, params };
      } catch {
        throw new WireError('invalid-member');
      }
      const { statement, mode, params } = taken;
      const body = encodeRequest({ queryHandle, statement, mode, params });
      const id = ++runs;
      const done = new Promise<RunResult>((settle) => {
        live.set(id, { sink, mode, status: null, delivered: 0, settle });
      });
      if (dead) fail(id, dead, true);
      else send({ type: 'start', runId: id, queryHandle, body });
      return { id, queryHandle, mode, done, close: () => abort(id, 'aborted') };
    },
    close: () => shut('closed'),
  };
}
