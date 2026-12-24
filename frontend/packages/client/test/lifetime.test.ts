import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Run, WorkerPort } from '../src/index.ts';
import type { FromWorker, RunEnd, ToWorker } from '../src/protocol.ts';
import { closeClients, createClient } from './clients.ts';

afterEach(closeClients);

const statement = { statement: 'RETURN 1', mode: 'read' } as const;
const response = { type: 'response', status: 200 };
const header = { type: 'header', columns: ['n'], bytes: 53 };
const cell = (value: number) => ({ type: 'int', value });
const row = (value: number) => ({ type: 'rows', rows: [[cell(value)]], bytes: [28] });
const released = { type: 'released' };
/** The end of a stream that delivered this many rows. */
const complete = (rows: number) => ({
  type: 'end',
  end: {
    kind: 'stream',
    status: 200,
    end: {
      handle: 'ABEiM0RVZneImaq7zN3u_w',
      effectiveDeadline: null,
      body: { kind: 'clean', rowsReturned: BigInt(rows) },
      delivered: rows,
      lone: false,
    },
  },
});
/** What a worker posts for a run that it was told to abort. */
const aborted = {
  type: 'end',
  end: { kind: 'failure', failure: 'aborted', status: 200 } as RunEnd,
};

/** Every promise that can settle without more input has, and its handlers have run. */
const turn = () => new Promise((done) => setTimeout(done));

function setup() {
  const sent: ToWorker[] = [];
  /** What settled or was ended, in order. */
  const log: string[] = [];
  let ended = false;
  const worker: WorkerPort = {
    postMessage: (message) => void sent.push(message),
    terminate: () => {
      ended = true;
      log.push('terminate');
    },
    onmessage: null,
    onerror: null,
    onmessageerror: null,
  };
  const client = createClient(() => worker);
  const sink = { header: vi.fn(), rows: vi.fn() };
  const say = (run: Run, ...messages: object[]) => {
    for (const message of messages) {
      // As with a `Worker`, nothing comes once it is ended.
      if (ended) return;
      worker.onmessage?.({ data: { runId: run.id, ...message } as FromWorker });
    }
  };
  const watch = (run: Run) => {
    void run.done.then((end) => {
      const how = end.kind === 'failure' ? end.failure : end.state;
      log.push(`done ${run.id} ${how}${'neverSent' in end ? ' unsent' : ''}`);
    });
    void run.released.then(() => log.push(`released ${run.id}`));
    return run;
  };
  const start = () => watch(client.start(statement, sink));
  /** What has happened since this was last asked. */
  const happened = async () => {
    await turn();
    return log.splice(0);
  };
  const aborts = () => sent.filter((message) => message.type === 'abort').map((each) => each.runId);
  return { client, worker, log, sent, sink, say, start, watch, happened, aborts };
}
type Under = ReturnType<typeof setup>;

describe('a run that ends by itself', () => {
  it('is done at its end and released only when the worker says so', async () => {
    const { start, say, happened } = setup();
    const run = start();
    say(run, response, header, row(1), complete(1));
    expect(await happened()).toEqual(['done 1 complete']);
    say(run, released);
    expect(await happened()).toEqual(['released 1']);
    expect(await run.released).toStrictEqual({});
  });

  it('is released once, and nothing that follows is heard', async () => {
    const { start, say, sink, happened, aborts } = setup();
    const run = start();
    const other = start();
    say(run, response, header, complete(0), released);
    expect(await happened()).toEqual(['done 1 complete', 'released 1']);
    say(run, released, response, header, row(1), complete(0), released, { type: 'more' });
    run.close();
    expect(await happened()).toEqual([]);
    expect(sink.header).toHaveBeenCalledTimes(1);
    expect(sink.rows).not.toHaveBeenCalled();
    expect(aborts()).toEqual([]);
    say(other, response);
    expect(await happened()).toEqual([]);
  });

  it.each<[string, object]>([
    ['a response', response],
    ['a header', header],
    ['rows', row(2)],
    ['a second end', complete(1)],
    ['a release that speaks of a cancel', { ...released, cancel: 'version-mismatch' }],
    ['a release with an empty cancel', { ...released, cancel: undefined }],
    ['an unknown message', { type: 'more' }],
  ])('takes %s after its end for a broken worker', async (_, message) => {
    const { start, say, sink, happened } = setup();
    const run = start();
    const open = start();
    say(run, response, header, row(1), complete(1));
    expect(await happened()).toEqual(['done 1 complete']);
    say(run, message);
    expect(await happened()).toEqual(['terminate', 'released 1', 'done 2 worker', 'released 2']);
    expect(sink.header).toHaveBeenCalledTimes(1);
    expect(sink.rows.mock.calls).toEqual([[[[cell(1)]], [28]]]);
    expect(await open.done).toMatchObject({ state: 'failed' });
  });

  it('is told to abort by a close that comes between its end and its release', async () => {
    const { start, say, sent, happened } = setup();
    const run = start();
    say(run, response, header, complete(0));
    run.close();
    expect(await happened()).toEqual(['done 1 complete']);
    expect(sent.slice(1)).toEqual([{ type: 'abort', runId: 1 }]);
    say(run, released);
    expect(await happened()).toEqual(['released 1']);
  });
});

describe('a run that is abandoned', () => {
  /** Each way of letting go of a run whose header has come, and what `done` then says. */
  const ways: [string, (under: Under, run: Run) => void, string][] = [
    ['closed', (_, run) => run.close(), 'aborted'],
    [
      'refused by its sink',
      ({ sink, say }, run) => {
        sink.rows.mockImplementationOnce(() => {
          throw new Error('no room');
        });
        say(run, row(1));
      },
      'sink',
    ],
  ];

  it.each(ways)('when %s stays until the worker releases it', async (_, abandon, how) => {
    const under = setup();
    const { start, say, sink, happened, aborts } = under;
    const run = start();
    say(run, response, header);
    abandon(under, run);
    expect(await happened()).toEqual([`done 1 ${how}`]);
    expect(aborts()).toEqual([1]);
    const taken = sink.rows.mock.calls.length;
    // What was on its way, then the worker's end to the abort.
    say(run, row(2), row(3), aborted);
    expect(await happened()).toEqual([]);
    expect(sink.rows).toHaveBeenCalledTimes(taken);
    expect(sink.header).toHaveBeenCalledTimes(1);
    say(run, released);
    expect(await happened()).toEqual(['released 1']);
  });

  it('counts what it drops, so that its end can be judged', async () => {
    const { start, say, sink, happened } = setup();
    const run = start();
    run.close();
    say(run, response, header, row(1), row(2), complete(2), released);
    expect(await happened()).toEqual(['done 1 aborted', 'released 1']);
    expect(sink.header).not.toHaveBeenCalled();
  });

  it.each<[string, 'header' | 'rows', (under: Under, run: Run) => void, string[]]>([
    ['header closes the run', 'header', (_, run) => run.close(), ['done 1 aborted']],
    ['rows close the run', 'rows', (_, run) => run.close(), ['done 1 aborted']],
    [
      'header closes the client',
      'header',
      ({ client }) => client.close(),
      ['terminate', 'done 1 closed', 'released 1'],
    ],
    [
      'rows close the client',
      'rows',
      ({ client }) => client.close(),
      ['terminate', 'done 1 closed', 'released 1'],
    ],
  ])('by a sink whose getter of %s is given nothing', async (_, name, close, log) => {
    const under = setup();
    const { client, say, watch, happened } = under;
    const taken = vi.fn();
    let run!: Run;
    const sink = {
      header: () => {},
      rows: () => {},
      get [name]() {
        close(under, run);
        return taken;
      },
    };
    run = watch(client.start(statement, sink));
    say(run, response, header, row(1));
    expect(await happened()).toEqual(log);
    expect(taken).not.toHaveBeenCalled();
  });

  it('gives each function of a sink that sink to work on', async () => {
    const { client, say } = setup();
    const sink = {
      seen: [] as string[],
      header() {
        this.seen.push('header');
      },
      rows() {
        this.seen.push('rows');
      },
    };
    say(client.start(statement, sink), response, header, row(1));
    expect(sink.seen).toEqual(['header', 'rows']);
  });

  it('before anything came drops all of it, also an end that is complete', async () => {
    const { start, say, sink, happened } = setup();
    const run = start();
    run.close();
    say(run, response, header, row(1), complete(1), released);
    expect(await happened()).toEqual(['done 1 aborted', 'released 1']);
    expect(sink.header).not.toHaveBeenCalled();
    expect(sink.rows).not.toHaveBeenCalled();
  });

  it('by its own sink, in the header, is given no row', async () => {
    const { client, sink, say, watch, happened } = setup();
    const run = watch(client.start(statement, sink));
    sink.header.mockImplementation(() => run.close());
    say(run, response, header, row(1), aborted, released);
    expect(await happened()).toEqual(['done 1 aborted', 'released 1']);
    expect(sink.rows).not.toHaveBeenCalled();
  });

  it.each<[string, object[]]>([
    ['a release before its end', [released]],
    ['an end without contents, which releases nothing', [{ type: 'end' }, released]],
    ['an end of another status', [{ type: 'end', end: { ...aborted.end, status: 201 } }]],
    ['an end that counts rows that did not come', [complete(1)]],
    ['a second response', [response]],
    ['a second header', [header]],
    ['a row of another width', [{ ...row(1), rows: [[cell(1), cell(2)]] }]],
    ['a row without its length', [{ ...row(1), bytes: [] }]],
    [
      'rows counted past the limit',
      [{ ...row(1), rows: Array(10_001).fill([cell(1)]), bytes: Array(10_001).fill(28) }],
    ],
    ['a second end', [aborted, aborted]],
    ['rows after its end', [aborted, row(1)]],
    ['a release that speaks of a cancel', [aborted, { ...released, cancel: 'version-mismatch' }]],
    ['an unknown message', [{ type: 'more' }]],
  ])('takes %s for a broken worker', async (_, messages) => {
    const { start, say, sink, happened } = setup();
    const run = start();
    say(run, response, header);
    run.close();
    expect(await happened()).toEqual(['done 1 aborted']);
    say(run, ...messages);
    expect(await happened()).toEqual(['terminate', 'released 1']);
    expect(sink.rows).not.toHaveBeenCalled();
  });

  it('is told to abort again by each close, and settles once', async () => {
    const { start, happened, aborts } = setup();
    const run = start();
    run.close();
    run.close();
    expect(await happened()).toEqual(['done 1 aborted']);
    expect(aborts()).toEqual([1, 1]);
  });

  it.each<[string, (client: Under['client'], run: Run) => void, string[], number[]]>([
    ['the run', (_, run) => run.close(), ['done 1 aborted'], [1]],
    ['the client', (client) => client.close(), ['terminate', 'done 1 closed', 'released 1'], []],
  ])(
    'by a sink that closes %s and then throws is ended by the close',
    async (_, close, log, ended) => {
      const { client, sink, say, watch, happened, aborts } = setup();
      const run = watch(client.start(statement, sink));
      sink.rows.mockImplementation(() => {
        close(client, run);
        throw new Error('no room');
      });
      say(run, response, header, row(1));
      expect(await happened()).toEqual(log);
      expect(aborts()).toEqual(ended);
    },
  );

  it('keeps a hung worker, until the client is closed', async () => {
    const { client, start, happened } = setup();
    const run = start();
    run.close();
    expect(await happened()).toEqual(['done 1 aborted']);
    await turn();
    expect(await happened()).toEqual([]);
    client.close();
    expect(await happened()).toEqual(['terminate', 'released 1']);
  });
});

describe('what a release says of a cancel', () => {
  /** A header and rows that leave no room for one more record, and the cut that counts them. */
  const cutRun = [
    response,
    header,
    { type: 'rows', rows: Array(49).fill([cell(1)]), bytes: Array(49).fill(1_048_576) },
    {
      type: 'end',
      end: { kind: 'cut', status: 200, limit: 'bytes', rows: 49, bytes: 51_380_277 },
    },
  ];
  const mismatch = { ...released, cancel: 'version-mismatch' };

  it.each<[string, object, object]>([
    ['another version', mismatch, { cancel: 'version-mismatch' }],
    ['nothing', released, {}],
  ])('is passed on after a cut: %s', async (_, message, value) => {
    const { start, say, happened } = setup();
    const run = start();
    say(run, ...cutRun, message);
    expect(await happened()).toEqual(['done 1 cut', 'released 1']);
    expect(await run.released).toStrictEqual(value);
  });

  /** What a run that was told to stop may end with, its cancel not yet spoken of. */
  const stoppedRun = [response, { type: 'end', end: { ...aborted.end, failure: 'stopped' } }];

  it.each<[string, object[], 'stop'?]>([
    ['an empty one after a stop', [...stoppedRun, { ...released, cancel: undefined }], 'stop'],
    ['another word after a stop', [...stoppedRun, { ...released, cancel: 'refused' }], 'stop'],
    ['an empty one after a cut', [...cutRun, { ...released, cancel: undefined }]],
    ['another word after a cut', [...cutRun, { ...released, cancel: 'refused' }]],
    ['one of a run that was not cut', [response, header, complete(0), mismatch]],
    ['one of a run that was aborted', [response, header, aborted, mismatch]],
  ])('takes %s for a broken worker', async (_, messages, stop) => {
    const { start, say, happened } = setup();
    const run = start();
    if (stop) run.stop();
    say(run, ...messages.slice(0, -1));
    await happened();
    say(run, ...messages.slice(-1));
    expect(await happened()).toEqual(['terminate', 'released 1']);
    expect(await run.released).toStrictEqual({});
  });
});

describe('the end of the worker', () => {
  /** Three runs: 1 open, 2 done and not released, 3 closed and not released. */
  function three() {
    const under = setup();
    const { start, say } = under;
    const runs = [start(), start(), start()] as const;
    say(runs[0], response, header);
    say(runs[1], response, header, complete(0));
    runs[2].close();
    return { ...under, runs };
  }
  const before = ['done 2 complete', 'done 3 aborted'];
  const after = (how: string) => [
    'terminate',
    `done 1 ${how}`,
    'released 1',
    'released 2',
    'released 3',
  ];

  it.each<[string, (under: ReturnType<typeof three>) => void, string]>([
    ['by client.close()', ({ client }) => client.close(), 'closed'],
    ['by an error', ({ worker }) => worker.onerror?.(), 'worker'],
    ['by a message that cannot be read', ({ worker }) => worker.onmessageerror?.(), 'worker'],
    ['by a message that does not fit', ({ say, runs }) => say(runs[0], response), 'worker'],
    [
      'by an abort that cannot be posted',
      ({ worker, runs }) => {
        worker.postMessage = () => {
          throw new Error('gone');
        };
        // Of a run that is done and not released.
        runs[1].close();
      },
      'worker',
    ],
  ])('%s settles and releases every run, once', async (_, happen, how) => {
    const under = three();
    expect(await under.happened()).toEqual(before);
    happen(under);
    expect(await under.happened()).toEqual(after(how));
    // Nothing is left to release, and no run takes anything more.
    under.client.close();
    for (const run of under.runs) run.close();
    expect(await under.happened()).toEqual([]);
  });

  it('comes before its runs are told', async () => {
    const { worker, log, start, say, happened } = setup();
    say(start(), response);
    // What a run resolved before this would be heard ahead of it.
    worker.terminate = () => queueMicrotask(() => log.push('terminated'));
    worker.onerror?.();
    expect(await happened()).toEqual(['terminated', 'done 1 worker', 'released 1']);
  });

  it('lets a handler of `done` close its run while the release is pending', async () => {
    const { start, say, happened, aborts } = setup();
    const run = start();
    void run.done.then(() => run.close());
    say(run, response, header, complete(0));
    expect(await happened()).toEqual(['done 1 complete']);
    expect(aborts()).toEqual([1]);
    say(run, released);
    expect(await happened()).toEqual(['released 1']);
  });

  it('lets a handler of `done` close the client, which ends the worker and releases', async () => {
    const { client, start, say, happened } = setup();
    const run = start();
    void run.done.then(() => client.close());
    say(run, response, header, complete(0));
    expect(await happened()).toEqual(['done 1 complete', 'terminate', 'released 1']);
  });

  it('lets a handler of `released` start a run and close the client', async () => {
    const { client, sink, start, say, watch, happened, sent } = setup();
    const run = start();
    const other = start();
    void run.released.then(() => {
      run.close();
      watch(client.start(statement, sink));
      client.close();
    });
    say(run, response, header, complete(0), released);
    expect(await happened()).toEqual([
      'done 1 complete',
      'released 1',
      'terminate',
      'done 2 closed',
      'released 2',
      'done 3 closed',
      'released 3',
    ]);
    expect(sent.map((message) => message.type)).toEqual(['start', 'start', 'start']);
    expect(await other.released).toStrictEqual({});
  });

  it.each<[string, (run: Run, say: Under['say']) => void]>([
    ['done', (run, say) => say(run, response, header, complete(0))],
    ['aborted', (run) => run.close()],
  ])(
    'by a start that cannot be posted, with one run %s, leaves it alone unsent',
    async (how, end) => {
      const { worker, start, say, happened } = setup();
      const open = start();
      end(start(), say);
      expect(await happened()).toEqual([how === 'done' ? 'done 2 complete' : 'done 2 aborted']);
      worker.postMessage = () => {
        throw new Error('gone');
      };
      const unsent = start();
      // Run 3 was settled before it could be watched, so what it says is heard last.
      expect(await happened()).toEqual([
        'terminate',
        'done 1 worker',
        'released 1',
        'released 2',
        'done 3 worker unsent',
        'released 3',
      ]);
      expect(await open.done).not.toHaveProperty('neverSent');
      expect(await unsent.done).toMatchObject({ neverSent: true, state: 'failed' });
    },
  );

  it.each<
    [string, () => { run: Run; watch: Under['watch']; happened: Under['happened'] }, string[]]
  >([
    [
      'no worker could be started',
      () => {
        const under = setup();
        const client = createClient(() => {
          throw new Error('no worker');
        });
        return { ...under, run: client.start(statement, under.sink) };
      },
      ['done 1 worker unsent', 'released 1'],
    ],
    [
      'reading its input closed the client',
      () => {
        const under = setup();
        const input = {
          ...statement,
          get statement() {
            under.client.close();
            return 'RETURN 1';
          },
        };
        const run = under.client.start(input, under.sink);
        expect(under.sent).toEqual([]);
        return { ...under, run };
      },
      ['terminate', 'done 1 closed unsent', 'released 1'],
    ],
  ])('leaves a run unsent and released at once when %s', async (_, make, log) => {
    const { run, watch, happened } = make();
    watch(run);
    expect(await happened()).toEqual(log);
  });
});

describe('a run told to stop, and what its worker may then say', () => {
  const stopped = { type: 'end', end: { kind: 'failure', failure: 'stopped', status: 200 } };

  it('takes a stopped end for a run that was not told for a broken worker', async () => {
    const { start, say, happened } = setup();
    const run = start();
    say(run, response, stopped);
    expect(await happened()).toEqual(['terminate', 'done 1 worker', 'released 1']);
  });

  it('is ended with its client when the stop cannot be posted', async () => {
    const { worker, start, happened } = setup();
    const run = start();
    worker.postMessage = () => {
      throw new Error('full');
    };
    run.stop();
    expect(await happened()).toEqual(['terminate', 'done 1 worker', 'released 1']);
  });
});
