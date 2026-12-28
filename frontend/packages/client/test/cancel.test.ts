import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Run } from '../src/index.ts';
import { closeClients } from './clients.ts';
import {
  type Answer,
  ack,
  answers,
  byHand,
  clean,
  connected,
  error,
  header,
  INVALID,
  meta,
  OTHER,
  overRows,
  run,
  serve,
  unanswered,
} from './harness.ts';

afterEach(closeClients);

/** What a cut at the row limit ends with: a header of 53 bytes and 10,000 rows of 28. */
const cutEnd = {
  type: 'end',
  runId: 1,
  end: { kind: 'cut', limit: 'rows', rows: 10_000, bytes: 280_053, status: 200 },
};
const UNREAD = 'The wire format version is not supported.';
const spaced = (length: number) => `${OTHER}${' '.repeat(length - 20)}`;

/** Headers and part of a body, which only the abort ends, by breaking it as native fetch does. */
const halfRead: Answer = async (signal) =>
  new Response(
    new ReadableStream({
      start(stream) {
        stream.enqueue(new TextEncoder().encode('{"format_version":4'));
        signal.addEventListener('abort', () =>
          stream.error(new DOMException('aborted', 'AbortError')),
        );
      },
    }),
  );
const held: [string, Answer][] = [
  ['before its answer', unanswered],
  ['with its body half read', halfRead],
];

const turn = () => new Promise((done) => setTimeout(done));

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe('the cancel request', () => {
  it('is sent once for a cut at the row limit, as this', async () => {
    const calls = serve(overRows);
    await run().ran;
    expect(calls.map(([url]) => url)).toEqual(['/query', '/query/cancel']);
    expect(calls[1]).toStrictEqual([
      '/query/cancel',
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: '{"format_version":3,"handle":"ABEiM0RVZneImaq7zN3u_w","control":{"reserved":{}}}',
        cache: 'no-store',
        redirect: 'error',
        credentials: 'omit',
        signal: expect.any(AbortSignal),
      },
    ]);
  });

  it('is sent once for a cut at the byte limit', async () => {
    const wide = `{"kind":"row","values":["${'x'.repeat(1_048_000)}"]}\n`;
    const calls = serve(header + wide.repeat(51));
    const { ran, of } = run();
    await ran;
    expect(of('end')).toMatchObject([{ end: { kind: 'cut', limit: 'bytes' } }]);
    expect(calls.map(([url]) => url)).toEqual(['/query', '/query/cancel']);
  });

  it.each<[string, string | Answer]>([
    ['a complete stream', header + clean],
    ['a finished response', `{${meta},"body":{"kind":"committed"}}`],
    [
      'a terminal alone',
      `{"kind":"terminal",${meta},"body":{"kind":"error","code":"SYNTAX_ERROR","message":"The statement is not valid."}}\n`,
    ],
    ['a refusal', answers(error('INVALID_ARGUMENT', INVALID), 400)],
    ['a failure', 'nonsense\n'],
    ['no answer', () => Promise.reject(new TypeError('network'))],
  ])('is not sent after %s', async (name, statement) => {
    const calls = serve(statement);
    const { posted, ran, of } = run();
    await ran;
    if (name === 'a finished response')
      expect(of('end')).toMatchObject([{ end: { kind: 'response' } }]);
    if (name === 'a terminal alone')
      expect(of('end')).toMatchObject([{ end: { kind: 'terminal' } }]);
    expect(calls.map(([url]) => url)).toEqual(['/query']);
    expect(posted.at(-1)).toStrictEqual({ type: 'released', runId: 1 });
  });

  it('is not sent for a run that was aborted before its cut was acted on', async () => {
    const controller = new AbortController();
    const body = new ReadableStream<Uint8Array>(
      {
        pull(stream) {
          controller.abort();
          // Native fetch would reject this read; delivering anyway is what reaches the check.
          stream.enqueue(new TextEncoder().encode(overRows));
        },
      },
      { highWaterMark: 0 },
    );
    const calls = serve(async () => new Response(body));
    const { posted, ran, of } = run(controller.signal);
    await ran;
    expect(of('end')).toMatchObject([{ end: { kind: 'cut' } }]);
    expect(calls.map(([url]) => url)).toEqual(['/query']);
    expect(posted.at(-1)).toStrictEqual({ type: 'released', runId: 1 });
  });

  it('is sent after the abort of the statement, is not tied to it, and `end` does not wait', async () => {
    const held = byHand();
    const calls = serve(overRows, held.answer);
    const { posted, ran, of } = run();
    await vi.waitFor(() => expect(of('end')).toHaveLength(1), { timeout: 30_000 });
    await turn();
    expect(of('released')).toEqual([]);
    expect(calls.statementAborted).toEqual([true]);
    expect(calls[1]?.[1].signal.aborted).toBe(false);
    held.settle(new Response(OTHER));
    await ran;
    expect(posted.at(-1)).toStrictEqual({
      type: 'released',
      runId: 1,
      cancel: 'version-mismatch',
    });
  });

  const broken: Answer = async () =>
    new Response(
      new ReadableStream({
        pull: (stream) => stream.error(new TypeError('cut off')),
      }),
    );
  it.each<[string, Answer, boolean]>([
    ['an acknowledgement', answers(ack), false],
    ['an acknowledgement of another version', answers(OTHER), true],
    ['a refusal', answers(error('INVALID_ARGUMENT', INVALID), 400), false],
    ['a refusal of another version', answers(error('INVALID_ARGUMENT', INVALID, 4), 400), true],
    ['another version at another status', answers(OTHER, 503), true],
    ['the word that ours is not read', answers(error('UNSUPPORTED_VERSION', UNREAD), 400), true],
    ['that word at 200', answers(error('UNSUPPORTED_VERSION', UNREAD)), false],
    ['an acknowledgement at 400', answers(ack, 400), false],
    ['an empty body', answers('', 403), false],
    ['no body', answers(null, 502), false],
    ['what is no JSON', answers('<html>'), false],
    ['what is not UTF-8', answers(Uint8Array.of(0x7b, 0xff, 0x7d)), false],
    ['a document cut short', answers('{"format_version":4'), false],
    [
      'that word in a document with no message',
      answers('{"format_version":3,"code":"UNSUPPORTED_VERSION"}', 400),
      false,
    ],
    ['a body that breaks', broken, false],
    ['no answer', () => Promise.reject(new TypeError('network')), false],
    ['another version in exactly 65,536 bytes', answers(spaced(65_536)), true],
    ['another version in one byte more', answers(spaced(65_537)), false],
  ])('is released after %s, with what it says of the version', async (_, cancel, mismatch) => {
    vi.useFakeTimers();
    let body: ReadableStream | null = null;
    serve(overRows, async (signal) => {
      const response = await cancel(signal);
      body = response.body;
      return response;
    });
    const { posted, ran, of } = run();
    await ran;
    expect([of('end').length, of('released').length]).toEqual([1, 1]);
    expect(posted.slice(-2)).toStrictEqual([
      cutEnd,
      { type: 'released', runId: 1, ...(mismatch && { cancel: 'version-mismatch' }) },
    ]);
    // Read to its end, over the bound, not text, or broken: no reader keeps hold of the body.
    expect((body as ReadableStream | null)?.locked ?? false).toBe(false);
    expect(vi.getTimerCount()).toBe(0);
  });

  it('asks for no more of an answer over the bound, and waits for that', async () => {
    let cancelled: (() => void) | undefined;
    let pulls = 0;
    const body = new ReadableStream<Uint8Array>(
      {
        pull: (stream) => {
          pulls++;
          stream.enqueue(new Uint8Array(40_000).fill(32));
        },
        cancel: () => new Promise<void>((done) => (cancelled = done)),
      },
      { highWaterMark: 0 },
    );
    serve(overRows, async () => new Response(body));
    const { ran, of } = run();
    await vi.waitFor(() => expect(cancelled).toBeDefined(), { timeout: 30_000 });
    await turn();
    expect([pulls, of('released').length]).toEqual([2, 0]);
    cancelled?.();
    await ran;
    expect(of('released')).toHaveLength(1);
  });

  it.each(held)('is broken off 1,000 ms after the statement, %s', async (_, cancel) => {
    vi.useFakeTimers();
    const calls = serve(overRows, cancel);
    const { posted, ran, of } = run();
    await vi.advanceTimersByTimeAsync(0);
    expect(of('end')).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(999);
    expect([calls[1]?.[1].signal.aborted, of('released').length]).toEqual([false, 0]);
    await vi.advanceTimersByTimeAsync(1);
    await ran;
    expect([calls[1]?.[1].signal.aborted, of('released').length]).toEqual([true, 1]);
    expect(posted.slice(-2)).toStrictEqual([cutEnd, { type: 'released', runId: 1 }]);
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each(held)('is broken off with its run, %s', async (_, cancel) => {
    vi.useFakeTimers();
    serve(overRows, cancel);
    const controller = new AbortController();
    const { posted, ran, of } = run(controller.signal);
    await vi.advanceTimersByTimeAsync(0);
    expect(of('released')).toEqual([]);
    controller.abort();
    await ran;
    expect(posted.at(-1)).toStrictEqual({ type: 'released', runId: 1 });
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe('a cut run whose cancel is pending, through the page and the worker', () => {
  // Neither side keeps the cancel's bound or an undelivered message.
  afterEach(() => expect(vi.getTimerCount()).toBe(0));

  /** A run that the worker has cut, with its cancel sent, by the time the page takes the header. */
  async function cutRun(cancel: Answer, atHeader?: (run: Run) => void) {
    vi.useFakeTimers();
    const made = await connected(cancel, { header: atHeader });
    expect(made.sentByHeader()).toBe(2);
    return made;
  }

  it.each(held)('ends the cancel when the run is closed, %s', async (_, cancel) => {
    const { run: settled, calls, seen, delivered } = await cutRun(cancel);
    expect(await settled.done).toMatchObject({ kind: 'cut', state: 'cut' });
    expect([calls[1]?.[1].signal.aborted, seen]).toEqual([false, {}]);
    settled.close();
    await delivered();
    expect(calls[1]?.[1].signal.aborted).toBe(true);
    expect(seen).toStrictEqual({ released: {} });
  });

  it.each<[string, string, (run: Run) => void]>([
    [
      'its sink throws',
      'sink',
      () => {
        throw new Error('full');
      },
    ],
    ['it is closed', 'aborted', (run) => run.close()],
  ])('ends the cancel when %s before the end has come', async (_, failure, atHeader) => {
    const { run: settled, calls, seen } = await cutRun(unanswered, atHeader);
    expect(await settled.done).toMatchObject({ kind: 'failure', failure });
    expect(calls[1]?.[1].signal.aborted).toBe(true);
    expect(seen).toStrictEqual({ released: {} });
  });

  it('keeps an abandoned run as it was told, whatever its cancel says later', async () => {
    const atHeader = (run: Run) => run.close();
    const { run: settled, seen } = await cutRun(answers(OTHER), atHeader);
    expect(await settled.done).toMatchObject({ kind: 'failure', failure: 'aborted' });
    expect(seen).toStrictEqual({ released: { cancel: 'version-mismatch' } });
  });

  it('is terminated, and only then released, when the client is closed', async () => {
    const { client, calls, seen, log, delivered } = await cutRun(unanswered);
    client.close();
    await delivered();
    expect(log).toEqual(['terminate', 'released']);
    expect(calls[1]?.[1].signal.aborted).toBe(true);
    expect(seen).toStrictEqual({ released: {} });
  });

  it('keeps the place of each run whose cancel is pending', async () => {
    const { client, run: first, calls, delivered } = await cutRun(unanswered);
    const input = { statement: 'RETURN 1', mode: 'read' } as const;
    const next = () => client.start(input, { header: () => {}, rows: () => {} });
    const runs = [first, next(), next()];
    const released: number[] = [];
    for (const run of runs) void run.released.then(() => released.push(run.id));
    await delivered();
    for (const run of runs) expect(await run.done).toMatchObject({ kind: 'cut' });
    const cancels = () =>
      calls
        .filter(([url]) => url === '/query/cancel')
        .map(([, init]) => [JSON.parse(init.body as string).handle, init.signal.aborted]);
    expect(cancels()).toEqual(runs.map((run) => [run.queryHandle, false]));
    expect(next).toThrow('too-many-runs');
    first.close();
    // Closed is not released.
    expect(next).toThrow('too-many-runs');
    await delivered();
    expect(released).toEqual([first.id]);
    next();
    expect(next).toThrow('too-many-runs');
    client.close();
    await delivered();
  });

  it('says of another version only at its release', async () => {
    const held = byHand();
    const { run: settled, seen, delivered } = await cutRun(held.answer);
    expect(seen).toEqual({});
    held.settle(new Response(OTHER));
    await delivered();
    expect(seen).toStrictEqual({ released: { cancel: 'version-mismatch' } });
    expect(await settled.done).toMatchObject({ state: 'cut' });
  });
});
