import type { StatementMode } from '@grax/wire';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { WorkerPort } from '../src/index.ts';
import type { FromWorker, RunEnd, ToWorker } from '../src/protocol.ts';
import { closeClients, createClient } from './clients.ts';

afterEach(() => {
  closeClients();
  // Here, so that a case that fails leaves neither behind.
  vi.useRealTimers();
  vi.restoreAllMocks();
});

const statement = { statement: 'RETURN 1', mode: 'read' } as const;
const response = { body: { kind: 'committed' } } as never;
const done: RunEnd = { kind: 'response', status: 200, response, rowsDropped: 0 };

function setup() {
  const sent: ToWorker[] = [];
  const worker: WorkerPort = {
    postMessage: (message) => sent.push(message),
    terminate: vi.fn(),
    onmessage: null,
    onerror: null,
    onmessageerror: null,
  };
  const client = createClient(() => worker);
  const sink = { header: vi.fn(), rows: vi.fn() };
  // As with a `Worker`, nothing comes once it is ended.
  const say = (data: FromWorker) =>
    vi.mocked(worker.terminate).mock.calls.length || worker.onmessage?.({ data });
  return { client, worker, sent, sink, say };
}
/** The end of a failure as a worker posts it, and as a read run that was sent is then told. */
const posted = (name: string, status: number | null = null) =>
  ({ kind: 'failure', failure: name, status }) as RunEnd;
const failure = (name: string, status: number | null = null) => ({
  kind: 'failure',
  failure: name,
  status,
  state: 'failed',
});

describe('client', () => {
  it('gives each run a handle of its own, also after a failure', async () => {
    const { client, sent, sink, say } = setup();
    const first = client.start(statement, sink);
    say({ type: 'end', runId: first.id, end: posted('network') });
    await first.done;
    const second = client.start(statement, sink);
    expect(second.queryHandle).not.toBe(first.queryHandle);
    expect(sent).toMatchObject([
      { type: 'start', runId: first.id, queryHandle: first.queryHandle },
      { type: 'start', runId: second.id, queryHandle: second.queryHandle },
    ]);
  });

  it('hands over what arrives and settles once, with the end it was told', async () => {
    const { client, sink, say } = setup();
    const { id, done: ended } = client.start(statement, sink);
    const body = { kind: 'clean', rowsReturned: 1n };
    const end = { kind: 'stream', status: 200, end: { body, delivered: 1, lone: false } } as never;
    say({ type: 'response', runId: id, status: 200 });
    say({ type: 'header', runId: id, columns: ['n'], bytes: 3 });
    say({ type: 'rows', runId: id, rows: [[1 as never]], bytes: [4] });
    say({ type: 'end', runId: id, end });
    say({ type: 'released', runId: id });
    say({ type: 'rows', runId: id, rows: [[2 as never]], bytes: [4] });
    expect(await ended).toStrictEqual({ ...(end as object), state: 'complete' });
    expect(sink.header.mock.calls).toEqual([[['n'], 3]]);
    expect(sink.rows.mock.calls).toEqual([[[[1]], [4]]]);
  });

  type Under = ReturnType<typeof setup> & { id: number };
  it.each<[string, (under: Under) => void, string]>([
    ['the run is closed', () => {}, 'aborted'],
    ['the client is closed', ({ client }) => client.close(), 'closed'],
    ['the worker throws', ({ worker }) => worker.onerror?.(), 'worker'],
    ['a message cannot be read', ({ worker }) => worker.onmessageerror?.(), 'worker'],
    [
      'the caller cannot take a row',
      ({ sink, say, id }) => {
        sink.header.mockImplementation(() => {
          throw new Error('no room');
        });
        say({ type: 'header', runId: id, columns: [], bytes: 1 });
      },
      'sink',
    ],
  ])('ends when %s', async (_, happen, name) => {
    const all = setup();
    const run = all.client.start(statement, all.sink);
    all.say({ type: 'response', runId: run.id, status: 200 });
    happen({ ...all, id: run.id });
    run.close();
    all.say({ type: 'end', runId: run.id, end: done });
    expect(await run.done).toEqual(failure(name, 200));
  });

  it('tells the worker to stop a run it closes, and stays ended after its worker', async () => {
    const { client, worker, sent, sink } = setup();
    client.start(statement, sink).close();
    expect(sent[1]).toEqual({ type: 'abort', runId: 1 });
    worker.onerror?.();
    const unsent = await client.start(statement, sink).done;
    expect(unsent).toEqual({ ...failure('worker'), neverSent: true });
    expect(sent).toHaveLength(2);
  });

  const stream = (kind: string, delivered: number, rows = delivered, lone = false) => ({
    type: 'end',
    end: {
      kind: lone ? 'terminal' : 'stream',
      status: 200,
      end: { body: { kind, rowsReturned: BigInt(rows) }, delivered, lone },
    },
  });
  const response200 = { type: 'response', status: 200 };
  const header = { type: 'header', columns: ['n'], bytes: 1 };
  const row = { type: 'rows', rows: [[1]], bytes: [1] };
  const ended = { type: 'end', end: done };
  const empty = { type: 'rows', rows: [], bytes: [] };
  const mismatch = (status: number | null, source: string | null = 'answer') => ({
    kind: 'version-mismatch',
    source,
    status,
  });
  /** An end by a terminal that refuses our version, with what `body` changes of it. */
  function refusing(body: object, delivered = 0, lone = true) {
    const error = { kind: 'error', code: 'UNSUPPORTED_VERSION', ...body };
    const end = { body: error, delivered, lone };
    return { type: 'end', end: { ...mismatch(200, 'terminal'), end } };
  }
  it.each<[string, (object | null)[]]>([
    ['nothing at all', [null]],
    ['a release before anything', [{ type: 'released' }]],
    ['a release before the end', [response200, header, row, { type: 'released' }]],
    ['an unknown type', [{ type: 'more' }]],
    ['a header before the response', [header]],
    ['a second response', [response200, response200]],
    ['a second header', [response200, header, header]],
    ['rows without a header', [response200, row]],
    ['an empty batch before the response', [empty]],
    ['an empty batch before the header', [response200, empty]],
    ['an empty batch after the header', [response200, header, empty]],
    ['a row of another width', [response200, header, { ...row, rows: [[1, 2]] }]],
    ['columns that are no list', [response200, { ...header, columns: 'n' }]],
    ['a header without its length', [response200, { ...header, bytes: '1' }]],
    ['a row that is no list', [response200, header, { ...row, rows: ['n'] }]],
    ['a row length that is no number', [response200, header, { ...row, bytes: ['1'] }]],
    ['a row length below one', [response200, header, { ...row, bytes: [-1] }]],
    ['a row length missing', [response200, header, { ...row, bytes: new Array(1) }]],
    ['row lengths that are no list', [response200, header, { ...row, bytes: new Uint8Array([1]) }]],
    ['rows that are no list', [response200, header, { ...row, rows: { length: 1 } }]],
    ['a column name that is no text', [response200, { ...header, columns: [1] }]],
    ['a header length of nothing', [response200, { ...header, bytes: 0 }]],
    ['a status that is none', [{ ...response200, status: 99 }]],
    ['a status beyond the last', [{ ...response200, status: 600 }]],
    ['a run not yet started', [{ ...response200, runId: 2 }]],
    ['a run number of nothing', [{ ...response200, runId: 0 }]],
    ['a run number that is no number', [{ ...response200, runId: '1' }]],
    ['a byte length too few', [response200, header, { ...row, bytes: [] }]],
    ['a count that was not delivered', [response200, header, row, stream('clean', 2)]],
    ['a terminal that declares other rows', [response200, header, row, stream('reason', 1, 2)]],
    ['a stream without a header', [response200, stream('clean', 0)]],
    ['a clean terminal alone', [response200, stream('clean', 0, 0, true)]],
    ['a response after a header', [response200, header, ended]],
    ['a version mismatch without an answer', [{ type: 'end', end: mismatch(null) }]],
    ['a mismatch of no source', [response200, { type: 'end', end: mismatch(200, null) }]],
    ['a mismatch of another source', [response200, { type: 'end', end: mismatch(200, 'page') }]],
    [
      'a refusal after a header',
      [response200, header, { type: 'end', end: mismatch(200, 'refusal') }],
    ],
    ['a refusing terminal of another code', [response200, refusing({ code: 'SYNTAX_ERROR' })]],
    [
      'a refusing terminal that is no error',
      [response200, refusing({ kind: 'reason', rowsReturned: 0n })],
    ],
    ['a refusing terminal with a count of its own', [response200, refusing({}, 1)]],
    ['a refusing terminal said to be alone after a header', [response200, header, refusing({}, 0)]],
    ['a refusing terminal said to follow a header', [response200, refusing({}, 0, false)]],
    ['an end with another status', [{ ...response200, status: 201 }, ended]],
    ['a failure only the page declares', [{ type: 'end', end: posted('closed') }]],
    ['an overdue end of a run with no deadline', [{ type: 'end', end: posted('overdue') }]],
  ])('takes %s for a broken worker', async (_, messages) => {
    const { client, worker, sink } = setup();
    const run = client.start(statement, sink);
    for (const message of messages) {
      worker.onmessage?.({ data: (message && { runId: run.id, ...message }) as never });
    }
    expect(await run.done).toMatchObject({ kind: 'failure', failure: 'worker' });
  });

  it.each<[string, object[], object]>([
    ['a refusal as a document', [response200], mismatch(200, 'refusal')],
    ['a refusal as a terminal alone', [response200], refusing({}).end],
    ['a refusal as a terminal after rows', [response200, header, row], refusing({}, 1, false).end],
  ])('takes %s', async (_, before, end) => {
    const { client, sink, say } = setup();
    const run = client.start(statement, sink);
    for (const message of [...before, { type: 'end', end }]) {
      say({ runId: run.id, ...message } as never);
    }
    expect(await run.done).toEqual({ ...end, state: 'failed' });
  });

  it('takes a version mismatch after rows, and sends the next run as any other', async () => {
    const { client, sent, sink, say } = setup();
    const first = client.start(statement, sink);
    for (const message of [response200, header, row, { type: 'end', end: mismatch(200) }]) {
      say({ runId: first.id, ...message } as never);
    }
    const end = await first.done;
    expect(end).toEqual({ ...mismatch(200), state: 'failed' });
    // Nothing is sent again by itself, and nothing is kept of the mismatch.
    expect(sent).toHaveLength(1);
    const next = client.start(statement, sink);
    expect(sent).toHaveLength(2);
    say({ type: 'response', runId: next.id, status: 200 });
    say({ type: 'end', runId: next.id, end: done });
    expect(await next.done).toEqual({ ...done, state: 'committed' });
  });

  const failedBy = (kind: string, lone: unknown, more: object = {}) => {
    const body = { kind: 'error', code: 'UNSUPPORTED_VERSION' };
    const end = { body, delivered: 0, lone, ...more };
    const source = kind === 'version-mismatch' ? { source: 'terminal' } : {};
    return { type: 'end', end: { kind, ...source, status: 200, end } };
  };
  it.each(['stream', 'terminal', 'version-mismatch'])(
    'takes a %s whose `lone` is no boolean for a broken worker',
    async (kind) => {
      for (const before of [[response200], [response200, header]]) {
        for (const lone of [undefined, null, 0, 1, '', 'false']) {
          const { client, sink, say } = setup();
          const run = client.start(statement, sink);
          for (const message of [...before, failedBy(kind, lone)]) {
            say({ runId: run.id, ...message } as never);
          }
          expect(await run.done).toEqual(failure('worker', 200));
        }
      }
    },
  );

  it.each<[string, object]>([
    ['no end at all', { type: 'end' }],
    ['a stream that ends with nothing', { type: 'end', end: { kind: 'terminal', status: 200 } }],
    ['a terminal without a body', failedBy('terminal', true, { body: undefined })],
    ['an error without its code', failedBy('terminal', true, { body: { kind: 'error' } })],
    ['a code that is no text', failedBy('terminal', true, { body: { kind: 'error', code: 1 } })],
    [
      'a reason terminal without its reason',
      failedBy('terminal', true, { body: { kind: 'reason', rowsReturned: 0n } }),
    ],
    [
      'a mismatch that ends with nothing',
      { type: 'end', end: { kind: 'version-mismatch', source: 'terminal', status: 200 } },
    ],
  ])('takes %s for a broken worker, and throws nothing', async (_, message) => {
    const { client, sink, say } = setup();
    const run = client.start(statement, sink);
    say({ runId: run.id, ...response200 } as never);
    expect(() => say({ runId: run.id, ...message } as never)).not.toThrow();
    expect(await run.done).toEqual(failure('worker', 200));
  });

  it('settles every run when its worker cannot start or be told, and silences its error', async () => {
    const { sink } = setup();
    const fails = () => {
      throw new Error('RETURN secret');
    };
    const none = createClient(fails);
    const unsent = { ...failure('worker'), neverSent: true };
    expect(await none.start(statement, sink).done).toEqual(unsent);
    for (const after of [0, 1]) {
      const { client, worker } = setup();
      let calls = 0;
      worker.postMessage = () => calls++ === after && fails();
      const run = client.start(statement, sink);
      run.close();
      expect(await run.done).toEqual(after ? failure('aborted') : unsent);
      expect(await client.start(statement, sink).done).toEqual(unsent);
    }
    const { worker } = setup();
    const preventDefault = vi.fn();
    worker.onerror?.({ preventDefault });
    expect(preventDefault).toHaveBeenCalled();
  });

  it('ignores what still comes for a run that has ended', async () => {
    const { client, sink, say } = setup();
    client.start(statement, sink).close();
    const next = client.start(statement, sink);
    say({ type: 'response', runId: 1, status: 200 });
    say({ type: 'end', runId: next.id, end: posted('network') });
    expect(await next.done).toEqual(failure('network'));
  });

  it('sends the parameters it was given, and says nothing of one it refuses', () => {
    const { client, sent, sink } = setup();
    client.start({ ...statement, params: new Map([['p', 'secret']]) }, sink);
    expect(sent).toMatchObject([{ body: expect.stringContaining('"params":{"p":"secret"}') }]);
    const bad = new Map([['secret', 'secret\ud800']]);
    expect(() => client.start({ ...statement, params: bad }, sink)).toThrow(
      /^wire: invalid-member$/,
    );
    expect(sent).toHaveLength(1);
  });

  it('reads each thing it was given once, and says of the run what it sent', () => {
    const { client, sent, sink } = setup();
    const reads: string[] = [];
    const once = <T>(name: string, value: T) => ({
      enumerable: true,
      get: () => {
        if (reads.includes(name)) throw new Error('read again');
        reads.push(name);
        return value;
      },
    });
    const input = Object.defineProperties({} as typeof statement, {
      statement: once('statement', 'RETURN 1'),
      mode: once('mode', 'write'),
      params: once('params', undefined),
      deadlineMs: once('deadlineMs', 30_000),
    });
    expect(client.start(input, sink).mode).toBe('write');
    expect(sent).toMatchObject([{ body: expect.stringContaining('"mode":"write"') }]);
    expect(reads).toEqual(['statement', 'mode', 'params', 'deadlineMs']);
  });

  it.each<[StatementMode, number | undefined, string]>([
    ['read', undefined, 'null'],
    ['write', undefined, '{"timeout_ms":20000}'],
    ['auto', undefined, '{"timeout_ms":20000}'],
    ['write', 20_000, '{"timeout_ms":20000}'],
    ['auto', 300_000, '{"timeout_ms":300000}'],
  ])('sends of a %s run with deadline %s: %s', (mode, deadlineMs, member) => {
    vi.useFakeTimers();
    const { client, sent, sink } = setup();
    const run = client.start({ ...statement, mode, deadlineMs }, sink);
    const ms = member === 'null' ? undefined : Number(/\d+/.exec(member));
    expect(sent).toMatchObject([
      { body: expect.stringContaining(`"requested_deadline":${member},`) },
    ]);
    expect([run.deadlineMs, (sent[0] as { deadlineMs?: number }).deadlineMs]).toEqual([ms, ms]);
    // The page sets no timer: the wait is the worker's.
    expect(vi.getTimerCount()).toBe(0);
  });

  it('refuses any other deadline, sends nothing and keeps no place', () => {
    const { client, sent, sink } = setup();
    const drawn = vi.spyOn(crypto, 'getRandomValues');
    const refused: [StatementMode, unknown][] = [
      ['read', 20_000],
      ['read', null],
      ['write', 19_999],
      ['write', 300_001],
      ['auto', 20_000.5],
      ['write', Number.NaN],
      ['write', Number.POSITIVE_INFINITY],
      ['write', '30000'],
      ['write', null],
    ];
    for (const [mode, deadlineMs] of refused) {
      const input = { ...statement, mode, deadlineMs: deadlineMs as number };
      expect(() => client.start(input, sink)).toThrow(/^wire: invalid-member$/);
    }
    expect([sent, drawn.mock.calls]).toEqual([[], []]);
    for (let place = 0; place < 3; place++) client.start(statement, sink);
    expect(sent).toHaveLength(3);
  });

  it('says only the kind of what reading its input throws, and sends nothing', () => {
    const { client, sent, sink } = setup();
    const input = Object.defineProperty({ ...statement }, 'mode', {
      get: () => {
        throw new Error('secret');
      },
    });
    expect(() => client.start(input, sink)).toThrow(/^wire: invalid-member$/);
    expect(sent).toEqual([]);
  });

  it('sends nothing for input that makes no request', () => {
    const { client, sent, sink } = setup();
    expect(() => client.start({ ...statement, mode: 'all' as 'read' }, sink)).toThrow('wire:');
    expect(sent).toEqual([]);
  });

  it('marks a run that cannot have been sent, and no other', async () => {
    const write = { statement: 'RETURN 1', mode: 'write' } as const;
    const unsent = { kind: 'failure', neverSent: true, state: 'failed' };
    const fails = () => {
      throw new Error('no worker');
    };
    const { sink } = setup();
    const none = createClient(fails);
    expect(await none.start(write, sink).done).toMatchObject(unsent);

    const told = setup();
    told.worker.postMessage = fails;
    expect(await told.client.start(write, sink).done).toMatchObject(unsent);

    const closed = setup();
    const input = {
      ...write,
      get statement() {
        closed.client.close();
        return 'RETURN 1';
      },
    };
    expect(await closed.client.start(input, sink).done).toMatchObject(unsent);
    expect(closed.sent).toEqual([]);

    // Once posted, the worker may have sent it, however the run ends.
    for (const end of ['close', 'error'] as const) {
      const { client, worker } = setup();
      const run = client.start(write, sink);
      if (end === 'close') client.close();
      else worker.onerror?.();
      const result = await run.done;
      expect(result.state).toBe('unknown');
      expect('neverSent' in result).toBe(false);
    }
  });

  it.each<[string, object[]]>([
    [
      'a refusal with a code of no list',
      [{ type: 'end', end: { kind: 'refused', status: 200, error: { code: 'NEW' } } }],
    ],
    [
      'a terminal with a code of no list',
      [failedBy('terminal', true, { body: { kind: 'error', code: 'NEW' } })],
    ],
    [
      'a terminal with a reason of no list',
      [failedBy('terminal', true, { body: { kind: 'reason', reason: 'new', rowsReturned: 0n } })],
    ],
  ])('takes %s for a broken worker, whose outcome is unknown', async (_, messages) => {
    const { client, sink, say } = setup();
    const run = client.start({ statement: 'RETURN 1', mode: 'write' }, sink);
    for (const message of [response200, ...messages]) {
      say({ runId: run.id, ...message } as never);
    }
    const result = await run.done;
    expect(result).toMatchObject({ kind: 'failure', failure: 'worker', state: 'unknown' });
    expect('neverSent' in result).toBe(false);
  });

  const refusal = { code: 'BUSY' };
  const clean = { body: { kind: 'clean', rowsReturned: 0n }, delivered: 0, lone: false };
  const reason = {
    body: { kind: 'reason', reason: 'deadline', rowsReturned: 0n },
    delivered: 0,
    lone: true,
  };
  const other = { kind: 'error', code: 'UNSUPPORTED_VERSION' };
  /** Each way a worker can end a run, as it may; `headed` says whether a header came first. */
  const ends: [string, boolean, object][] = [
    ['stream', true, { kind: 'stream', end: clean }],
    ['terminal', false, { kind: 'terminal', end: reason }],
    ['response', false, { kind: 'response', response, rowsDropped: 0 }],
    ['refused', false, { kind: 'refused', error: refusal }],
    ['answer mismatch', false, { kind: 'version-mismatch', source: 'answer' }],
    ['refusal mismatch', false, { kind: 'version-mismatch', source: 'refusal' }],
    [
      'terminal mismatch',
      false,
      {
        kind: 'version-mismatch',
        source: 'terminal',
        end: { body: other, delivered: 0, lone: true },
      },
    ],
    ['failure', false, { kind: 'failure', failure: 'network' }],
  ];
  const claims = [{ state: 'complete' }, { text: 'it did not run' }, { neverSent: true }];
  it.each(ends)('takes no verdict of the worker on a %s', async (_, headed, end) => {
    for (const claim of [{}, ...claims]) {
      const { client, sink, say } = setup();
      const run = client.start({ statement: 'RETURN 1', mode: 'write' }, sink);
      const before = headed ? [response200, header] : [response200];
      for (const message of [...before, { type: 'end', end: { ...end, status: 200, ...claim } }]) {
        say({ runId: run.id, ...message } as never);
      }
      const result = await run.done;
      if (Object.keys(claim).length === 0) {
        expect(result.kind).toBe((end as { kind: string }).kind);
      } else {
        expect(result).toStrictEqual({
          kind: 'failure',
          failure: 'worker',
          status: 200,
          state: 'unknown',
        });
      }
    }
  });
});
