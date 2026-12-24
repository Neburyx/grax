import { afterEach, describe, expect, it, vi } from 'vitest';
import { type Run, RunRefused, type WorkerPort } from '../src/index.ts';
import type { FromWorker, ToWorker } from '../src/protocol.ts';
import { closeClients, createClient } from './clients.ts';

afterEach(() => {
  closeClients();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

const statement = { statement: 'RETURN 1', mode: 'read' } as const;
const response = { type: 'response', status: 200 };
const header = { type: 'header', columns: ['n'], bytes: 53 };
const released = { type: 'released' };
const complete = {
  type: 'end',
  end: {
    kind: 'stream',
    status: 200,
    end: { body: { kind: 'clean', rowsReturned: 0n }, delivered: 0, lone: false },
  },
};

function setup() {
  const sent: ToWorker[] = [];
  const worker: WorkerPort = {
    postMessage: (message) => void sent.push(message),
    terminate: vi.fn(),
    onmessage: null,
    onerror: null,
    onmessageerror: null,
  };
  const client = createClient(() => worker);
  const sink = { header: vi.fn(), rows: vi.fn() };
  const start = () => client.start(statement, sink);
  const say = (run: Run, ...messages: object[]) => {
    for (const message of messages) {
      // As with a `Worker`, nothing comes once it is ended.
      if (vi.mocked(worker.terminate).mock.calls.length) return;
      worker.onmessage?.({ data: { runId: run.id, ...message } as FromWorker });
    }
  };
  return { client, worker, sent, sink, start, say };
}
type Under = ReturnType<typeof setup> & { run: Run };

/** How many more runs the tab takes: found by taking them, and giving them up again. */
function room(): number {
  const spare = setup();
  let taken = 0;
  try {
    for (; taken < 4; taken++) spare.start();
  } catch (error) {
    expect(error).toBeInstanceOf(RunRefused);
  }
  spare.client.close();
  return taken;
}

const fails = () => {
  throw new Error('gone');
};

describe('a fourth run', () => {
  it('is refused with its reason, and nothing of it is read, drawn or sent', () => {
    const { client, sink, start, say, sent } = setup();
    const runs = [start(), start(), start()];
    const read = vi.fn(() => 'RETURN 1');
    const input = {
      get statement() {
        return read();
      },
      get mode() {
        return read() as 'read';
      },
      get params() {
        return read() as never;
      },
    };
    const drawn = vi.spyOn(crypto, 'getRandomValues');
    let refusal: unknown;
    try {
      client.start(input, sink);
    } catch (error) {
      refusal = error;
    }
    expect(refusal).toBeInstanceOf(RunRefused);
    expect(refusal).toMatchObject({ reason: 'too-many-runs', name: 'RunRefused' });
    expect([read.mock.calls.length, drawn.mock.calls.length, sent.length]).toEqual([0, 0, 3]);
    say(runs[0] as Run, response, header, complete, released);
    // The refused one used no number.
    expect(start().id).toBe(4);
  });

  it('is refused by every client of the tab, a dead one too', () => {
    const [first, second, third] = [setup(), setup(), setup()];
    const run = first.start();
    first.start();
    second.start();
    expect(third.start).toThrow(RunRefused);
    expect(createClient(fails).start.bind(null, statement, third.sink)).toThrow(RunRefused);
    first.say(run, response, header, complete, released);
    expect(third.start().id).toBe(1);
    expect(second.start).toThrow(RunRefused);
  });
});

describe('the place of a run', () => {
  const ended = [response, header, complete];
  const throwingSink = ({ run, say, sink }: Under) => {
    sink.header.mockImplementation(fails);
    say(run, response, header);
  };
  it.each<[string, (under: Under) => void, number]>([
    ['it is open', () => {}, 2],
    ['it is done', ({ run, say }) => say(run, ...ended), 2],
    ['it is closed', ({ run }) => run.close(), 2],
    ['its sink has thrown', throwingSink, 2],
    ['it is released', ({ run, say }) => say(run, ...ended, released), 3],
    ['it is released twice over', ({ run, say }) => say(run, ...ended, released, released), 3],
    [
      'it is released after a close',
      ({ run, say }) => {
        run.close();
        say(run, ...ended, released);
      },
      3,
    ],
    [
      'it is released after its sink threw',
      (under) => {
        throwingSink(under);
        under.say(under.run, complete, released);
      },
      3,
    ],
    ['its client is closed', ({ client }) => client.close(), 3],
    ['its worker fails', ({ worker }) => worker.onerror?.(), 3],
    ['a message cannot be read', ({ worker }) => worker.onmessageerror?.(), 3],
    ['its worker says what it may not', ({ run, say }) => say(run, released), 3],
    [
      'its abort cannot be posted',
      ({ run, worker }) => {
        worker.postMessage = fails;
        run.close();
      },
      3,
    ],
  ])('when %s, leaves room as it should', (_, happen, free) => {
    const under = setup();
    const run = under.start();
    happen({ ...under, run });
    expect(room()).toBe(free);
  });

  it('is not held by a run that was never posted', () => {
    const { worker, start, sink } = setup();
    createClient(fails).start(statement, sink);
    expect(room()).toBe(3);
    worker.postMessage = fails;
    start();
    expect(room()).toBe(3);
  });

  it('is given up by `client.close()` for the runs of that client only', () => {
    const [first, second] = [setup(), setup()];
    first.start();
    first.start();
    second.start();
    first.client.close();
    expect(room()).toBe(2);
  });

  it.each<[string, () => unknown, string]>([
    [
      'reading the input',
      () =>
        setup().client.start(
          {
            get statement(): string {
              return fails();
            },
            mode: 'read',
          },
          setup().sink,
        ),
      'wire: invalid-member',
    ],
    [
      'encoding it',
      () => setup().client.start({ ...statement, mode: 'all' as 'read' }, setup().sink),
      'wire:',
    ],
    [
      'drawing the handle',
      () => {
        vi.stubGlobal('crypto', { getRandomValues: fails });
        return setup().start();
      },
      'gone',
    ],
  ])('is given up when %s throws', (name, attempt, message) => {
    const drawn = vi.spyOn(crypto, 'getRandomValues');
    for (let i = 0; i < 4; i++) expect(attempt).toThrow(message);
    // No handle is drawn for input that cannot be read.
    if (name === 'reading the input') expect(drawn).not.toHaveBeenCalled();
    vi.unstubAllGlobals();
    expect(room()).toBe(3);
  });
});

describe('reading the input', () => {
  it('is over before the handle is drawn', () => {
    const { client, sink } = setup();
    const order: string[] = [];
    const real = crypto.getRandomValues.bind(crypto);
    vi.spyOn(crypto, 'getRandomValues').mockImplementation((array) => {
      order.push('draw');
      return real(array as Uint8Array<ArrayBuffer>) as typeof array;
    });
    const read = <T>(name: string, value: T) => {
      order.push(name);
      return value;
    };
    client.start(
      {
        get statement() {
          return read('statement', 'RETURN 1');
        },
        get mode() {
          return read('mode', 'read' as const);
        },
        get params() {
          return read('params', undefined as never);
        },
      },
      sink,
    );
    expect(order).toEqual(['statement', 'mode', 'params', 'draw']);
  });

  it('cannot get past the limit by starting runs itself', () => {
    const [first, second] = [setup(), setup()];
    const refused: unknown[] = [];
    let reads = 0;
    const input = (depth: number) => ({
      mode: 'read' as const,
      get statement() {
        reads++;
        try {
          (depth % 2 ? first : second).client.start(input(depth + 1), first.sink);
        } catch (error) {
          refused.push(error);
        }
        return 'RETURN 1';
      },
    });
    first.client.start(input(0), first.sink);
    expect([reads, first.sent.length + second.sent.length]).toEqual([3, 3]);
    expect(refused).toEqual([expect.any(RunRefused)]);
    expect(room()).toBe(0);
  });

  it('gives up its own place when it lets a refusal through', () => {
    const { client, start, sink } = setup();
    start();
    start();
    const input = {
      ...statement,
      get statement() {
        start();
        return 'RETURN 1';
      },
    };
    expect(() => client.start(input, sink)).toThrow('wire: invalid-member');
    expect(room()).toBe(1);
  });

  it.each<[string, boolean, number]>([
    ['its own client, and the run is never sent', true, 3],
    ['another client, whose places are free again', false, 2],
  ])('may close %s', async (_, own, free) => {
    const [under, other] = [setup(), setup()];
    other.start();
    other.start();
    if (own) other.client.close();
    const input = {
      ...statement,
      get statement() {
        (own ? under : other).client.close();
        return 'RETURN 1';
      },
    };
    const run = under.client.start(input, under.sink);
    expect(room()).toBe(free);
    expect(under.sent).toHaveLength(own ? 0 : 1);
    if (own) expect(await run.done).toMatchObject({ failure: 'closed', neverSent: true });
  });
});
