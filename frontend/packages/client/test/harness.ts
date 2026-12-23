/** What the tests of a run's cancel share: answers, a stubbed fetch, and the real worker. */
import { vi } from 'vitest';
import { execute } from '../src/execute.ts';
import type { Run, WorkerPort } from '../src/index.ts';
import type { FromWorker, ToWorker } from '../src/protocol.ts';
import { createClient } from './clients.ts';

export const HANDLE = 'ABEiM0RVZneImaq7zN3u_w';
export const header = '{"kind":"header","format_version":2,"columns":["n"]}\n';
export const row = '{"kind":"row","values":[1]}\n';
export const clean = `{"kind":"terminal","format_version":2,"handle":"${HANDLE}","body":{"kind":"clean","stats":{"rows_returned":0}}}\n`;
/** One row more than may be kept. */
export const overRows = header + row.repeat(10_001);
export const meta = `"format_version":2,"handle":"${HANDLE}"`;
export const ack = '{"format_version":2}';
export const OTHER = '{"format_version":3}';
export const INVALID = 'The operation received an invalid argument.';
export const error = (code: string, message: string, version = 2) =>
  `{"format_version":${version},"code":"${code}","message":"${message}"}`;

/** `body` is that of the request answered. */
export type Answer = (signal: AbortSignal, body?: string) => Promise<Response>;
export const answers =
  (body: ConstructorParameters<typeof Response>[0], status = 200): Answer =>
  async () =>
    new Response(body, { status });
/** A fetch answered by hand, which its abort ends too, as native fetch does. */
export function byHand() {
  let settle: ((end: Response | Error) => void) | undefined;
  const answer: Answer = (signal) =>
    new Promise((resolve, reject) => {
      const abort = () => settle?.(new DOMException('aborted', 'AbortError'));
      settle = (end) => {
        signal.removeEventListener('abort', abort);
        if (end instanceof Response) resolve(end);
        else reject(end);
      };
      if (signal.aborted) abort();
      else signal.addEventListener('abort', abort);
    });
  return { answer, settle: (end: Response | Error) => settle?.(end) };
}
/** A request that only its abort ends. */
export const unanswered: Answer = (signal) => byHand().answer(signal);

/** A fetch that answers the statement and the cancel, and keeps what was asked. */
export function serve(statement: string | Answer, cancel: Answer = answers(ack)) {
  const calls: [string, RequestInit & { signal: AbortSignal }][] = [];
  /** Whether the statement's request had been aborted, as each cancel was sent. */
  const statementAborted: (boolean | undefined)[] = [];
  vi.stubGlobal('fetch', (url: string, init: RequestInit & { signal: AbortSignal }) => {
    calls.push([url, init]);
    if (url === '/query/cancel') {
      statementAborted.push(calls[0]?.[1].signal.aborted);
      return cancel(init.signal);
    }
    if (typeof statement !== 'string') return statement(init.signal, String(init.body));
    return Promise.resolve(new Response(statement));
  });
  return Object.assign(calls, { statementAborted });
}

export const start = { type: 'start', runId: 1, queryHandle: HANDLE, body: '' } as const;

/** One run of the worker's own. `stop` is the call that it hands out. */
export function run(
  signal = new AbortController().signal,
  also: (message: FromWorker) => void = () => {},
  deadlineMs?: number,
) {
  const posted: FromWorker[] = [];
  let hand: ((askedAt: number) => void) | undefined;
  const ran = execute(
    { ...start, ...(deadlineMs !== undefined && { deadlineMs }) },
    signal,
    (message) => {
      posted.push(message);
      also(message);
    },
    (stop) => {
      hand = stop;
    },
  );
  const of = (type: string) => posted.filter((message) => message.type === type);
  return { posted, ran, of, stop: (askedAt: number) => hand?.(askedAt) };
}

export interface Page {
  statement?: string | Answer;
  mode?: 'read' | 'write' | 'auto';
  deadlineMs?: number;
  /** Run as the page takes the header, and each batch of rows. */
  header?: (run: Run) => void;
  rows?: (run: Run) => void;
  /** Run as the worker posts a message, which the page does not have yet. */
  posted?: (message: FromWorker, run: Run) => void;
}

/**
 * The real worker behind a port that delivers on a later turn, as a `Worker` does, with a run
 * started. The timers must be fake already.
 */
export async function connected(cancel: Answer, page: Page = {}) {
  const { statement = overRows, mode = 'read', deadlineMs } = page;
  let ended = false;
  let started: Run | undefined;
  const log: string[] = [];
  /** What the page told the worker. */
  const wire: ToWorker[] = [];
  const scope = {
    onmessage: null as null | ((event: { data: ToWorker }) => unknown),
    postMessage: (data: FromWorker) => {
      if (started) page.posted?.(data, started);
      setTimeout(() => ended || port.onmessage?.({ data }));
    },
  };
  const port: WorkerPort = {
    postMessage: (data) => {
      wire.push(data);
      setTimeout(() => ended || scope.onmessage?.({ data }));
    },
    terminate: () => {
      ended = true;
      // A real worker's requests and timers end with it; this one is told to end its own.
      for (let runId = 1; runId <= 4; runId++) {
        void scope.onmessage?.({ data: { type: 'abort', runId } });
      }
      // Comes before the word of any release that was not made before this call.
      queueMicrotask(() => log.push('terminate'));
    },
    onmessage: null,
    onerror: null,
    onmessageerror: null,
  };
  vi.stubGlobal('self', scope);
  vi.resetModules();
  await import('../src/worker.ts');
  const calls = serve(statement, cancel);
  const client = createClient(() => port);
  let sentByHeader = 0;
  started = client.start(
    { statement: 'RETURN 1', mode, ...(deadlineMs !== undefined && { deadlineMs }) },
    {
      header: () => {
        sentByHeader = calls.length;
        page.header?.(started as Run);
      },
      rows: () => page.rows?.(started as Run),
    },
  );
  const seen: { released?: object } = {};
  void started.released.then((value) => {
    log.push('released');
    seen.released = value;
  });
  /** Long enough for every message to be delivered, and far short of the cancel's bound. */
  const delivered = () => vi.advanceTimersByTimeAsync(10);
  await delivered();
  return {
    client,
    run: started,
    calls,
    seen,
    log,
    wire,
    delivered,
    sentByHeader: () => sentByHeader,
  };
}

/** A clock that starts at a round number, so that what is reckoned from it is exact. */
const ORIGIN = 1_000_000;

/** Fake timers, and a clock that can be set ahead of them: what a timer that is late looks like. */
export function fakeClock() {
  vi.useFakeTimers();
  const elapsed = performance.now.bind(performance);
  let ahead = 0;
  const now = () => elapsed() + ahead;
  vi.stubGlobal('performance', { timeOrigin: ORIGIN, now });
  return {
    /** The moment now, as the page sends it. */
    now: () => ORIGIN + now(),
    jump: (ms: number) => {
      ahead += ms;
    },
  };
}
