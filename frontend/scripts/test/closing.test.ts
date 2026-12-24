import { Server } from 'node:http';
import { expect, it, onTestFinished, vi } from 'vitest';
import { closing, type Own } from '../../e2e/closing.ts';

/** Nothing answers there: refused, and not merely unanswered. */
const refused = (origin: string) =>
  expect(fetch(origin, { signal: AbortSignal.timeout(5_000) })).rejects.toThrow('fetch failed');

/** A promise and the way to settle it. */
function held() {
  let release = () => {};
  const done = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { done, release };
}

/** All that can happen without another turn of the event loop has happened. */
const turn = () => new Promise((done) => setImmediate(done));

/**
 * A call of `closing` whose body is the test's to drive, with the clean-up that a runner would call.
 */
function driven() {
  let over: () => Promise<void> = async () => {};
  let own: Own | undefined;
  const body = held();
  const ran = closing(
    async (given) => {
      own = given;
      await body.done;
    },
    (close) => {
      over = close;
      onTestFinished(() => close().catch(() => {}));
    },
  );
  // Looked at by each case that ends the body.
  ran.catch(() => {});
  return { own: own as Own, over: () => over(), end: body.release, ran };
}

it('closes all that was started, also when the start of something else fails', async () => {
  const origins: string[] = [];
  let closed = false;
  const failed = closing(async ({ listen, later }) => {
    for (const _ of [1, 2]) origins.push(await listen((_, response) => response.end()));
    later(async () => {
      // Not at once: the end has to wait for it.
      await new Promise((done) => setTimeout(done, 20));
      closed = true;
    });
    const signal = AbortSignal.timeout(5_000);
    for (const origin of origins) expect((await fetch(origin, { signal })).status).toBe(200);
    throw new Error('no development server');
  }, onTestFinished);
  await expect(failed).rejects.toThrow('no development server');
  expect(closed).toBe(true);
  expect(origins).toHaveLength(2);
  for (const origin of origins) await refused(origin);
});

it.each([
  ['the body succeeds', false],
  ['the body fails', true],
])('waits for every closer and reports each failure when %s', async (_, fails) => {
  let closed = false;
  const body = new Error('the test');
  const failed = closing(async ({ later }) => {
    later(() => {
      throw new Error('at once');
    });
    later(() => Promise.reject(new Error('refused')));
    later(async () => {
      await new Promise((done) => setTimeout(done, 20));
      closed = true;
    });
    if (fails) throw body;
  }, onTestFinished);
  const error = await failed.then(
    () => expect.unreachable(),
    (reason: AggregateError) => reason,
  );
  expect(closed).toBe(true);
  const said = [...(fails ? ['the test'] : []), 'at once', 'refused'];
  expect(error.errors.map(({ message }) => message)).toEqual(said);
  expect(error.message).toBe(said.map((message) => `Error: ${message}`).join('\n'));
  expect(error.cause).toBe(fails ? body : undefined);
});

it('closes what a body that never ends has started, when it is told that the test is over', async () => {
  let over: () => Promise<void> = async () => {};
  let started = (_: string) => {};
  const origin = new Promise<string>((done) => {
    started = done;
  });
  void closing(
    async ({ listen }) => {
      started(await listen((_, response) => response.end()));
      await new Promise(() => {});
    },
    (close) => {
      over = close;
      onTestFinished(close);
    },
  );
  const at = await origin;
  await over();
  await refused(at);
});

it.each(['the body', 'the runner'])(
  'makes each clean-up wait for the one that runs, when %s asks first',
  async (first) => {
    const { own, over, end, ran } = driven();
    const closer = held();
    own.later(() => closer.done);
    const done: string[] = [];
    let runner: Promise<unknown> = Promise.resolve();
    const askRunner = () => {
      runner = over().then(() => done.push('the runner'));
    };
    if (first === 'the runner') askRunner();
    end();
    const body = ran.then(() => done.push('the body'));
    await turn();
    if (first === 'the body') askRunner();
    await turn();
    expect(done).toEqual([]);
    closer.release();
    await Promise.all([runner, body]);
    expect(done).toHaveLength(2);
  },
);

it('closes at once what is given to it after the clean-up began, and listens no more', async () => {
  const { own, over, end, ran } = driven();
  await over();
  let closed = false;
  own.later(async () => {
    closed = true;
  });
  expect(closed).toBe(true);
  await expect(own.listen((_, response) => response.end())).rejects.toThrow('the test is over');
  end();
  await ran;
});

it('says what failed in closing what was given to it late', async () => {
  const { own, over, end, ran } = driven();
  await over();
  own.later(() => Promise.reject(new Error('late')));
  end();
  await expect(ran).rejects.toThrow('late');
});

it('says it to the runner, when the body never ends', async () => {
  const { own, over } = driven();
  await over();
  own.later(() => Promise.reject(new Error('late')));
  await expect(over()).rejects.toThrow('late');
});

it('leaves closed a server that was about to listen when the clean-up began', async () => {
  const { own, over, end, ran } = driven();
  const made: Server[] = [];
  const listen = Server.prototype.listen;
  const spy = vi.spyOn(Server.prototype, 'listen').mockImplementation(function (
    this: Server,
    ...args
  ) {
    made.push(this);
    return listen.apply(this, args as Parameters<typeof listen>);
  });
  onTestFinished(() => spy.mockRestore());
  const asked = own.listen((_, response) => response.end());
  const refusal = expect(asked).rejects.toThrow('the test is over');
  expect(made[0]?.listening).toBe(false);
  await over();
  await refusal;
  expect(made.map((server) => server.listening)).toEqual([false]);
  end();
  await ran;
});
