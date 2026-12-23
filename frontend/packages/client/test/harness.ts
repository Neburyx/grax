/** What the tests of a run's requests share: answers, a stubbed fetch, and the real worker. */
import { expect, vi } from 'vitest';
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
export type Answer = (signal: AbortSignal) => Promise<Response>;
export const answers =
  (body: ConstructorParameters<typeof Response>[0], status = 200): Answer =>
  async () =>
    new Response(body, { status });
/** A request that only its abort ends. */
export const unanswered: Answer = (signal) =>
  new Promise((_, reject) => {
    signal.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
  });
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
    if (typeof statement !== 'string') return statement(init.signal);
    return Promise.resolve(new Response(statement));
  });
  return Object.assign(calls, { statementAborted });
}

export const start = { type: 'start', runId: 1, queryHandle: HANDLE, body: '' } as const;

export function run(signal = new AbortController().signal) {
  const posted: FromWorker[] = [];
  const ran = execute(start, signal, (message) => posted.push(message));
  const of = (type: string) => posted.filter((message) => message.type === type);
  return { posted, ran, of };
}

export const turn = () => new Promise((done) => setTimeout(done));

/** Long enough for every message to be delivered, and far short of the cancel's bound. */
export const delivered = () => vi.advanceTimersByTimeAsync(10);
/**
 * The real worker behind a port that delivers on a later turn, as a `Worker` does. `atHeader` runs
 * as the page takes the header: by then the worker has cut and sent its cancel, and the page has
 * not been told.
 */
export async function connected(cancel: Answer, atHeader: (run: Run) => void = () => {}) {
  vi.useFakeTimers();
  let ended = false;
  const log: string[] = [];
  const scope = {
    onmessage: null as null | ((event: { data: ToWorker }) => unknown),
    postMessage: (data: FromWorker) => void setTimeout(() => ended || port.onmessage?.({ data })),
  };
  const port: WorkerPort = {
    postMessage: (data) => void setTimeout(() => ended || scope.onmessage?.({ data })),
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
  const calls = serve(overRows, cancel);
  const client = createClient(() => port);
  let sentByHeader = 0;
  const started: Run = client.start(
    { statement: 'RETURN 1', mode: 'read' },
    {
      header: () => {
        sentByHeader = calls.length;
        atHeader(started);
      },
      rows: () => {},
    },
  );
  const seen: { released?: object } = {};
  void started.released.then((value) => {
    log.push('released');
    seen.released = value;
  });
  await delivered();
  expect(sentByHeader).toBe(2);
  return { client, run: started, calls, seen, log };
}
