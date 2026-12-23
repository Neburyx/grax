/** The relay that holds answers back, with plain servers on both sides of it. */
import { once } from 'node:events';
import { createServer, type IncomingMessage, request, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { expect, it, onTestFinished, vi } from 'vitest';
import { closing, type Own } from '../../e2e/closing.ts';
import { type Holding, holding } from '../../e2e/holding.ts';

const BODY = '{"query_handle":"h"}';
const MIB = 1 << 20;
/** More than the buffers between the two ends hold. */
const TOTAL = 64 * MIB;
/** All the waits of one case end by this, well before the case itself is given up. */
const DEADLINE = 15_000;
vi.setConfig({ testTimeout: 2 * DEADLINE });

/** Writes the total, only while there is room: what it has written has been read, or is buffered. */
function pump(response: ServerResponse) {
  const taken = { bytes: 0 };
  const piece = Buffer.alloc(MIB / 16, 'x');
  const more = () => {
    while (taken.bytes < TOTAL) {
      taken.bytes += piece.length;
      if (!response.write(piece)) return void response.once('drain', more);
    }
    response.end('\n4\n');
  };
  more();
  return taken;
}

/** A relay in front of a server that answers as told. */
async function between(
  own: Own,
  how: Holding,
  answer: (response: ServerResponse) => void = () => {},
  /** What the relay's answers buffer before they say that they are full. */
  highWaterMark?: number,
  /** Given each of the relay's answers before the relay is. */
  seen: (response: ServerResponse) => void = () => {},
) {
  const end = performance.now() + DEADLINE;
  const signal = AbortSignal.timeout(DEADLINE);
  const until = (what: () => unknown, interval = 10) =>
    expect.poll(what, { interval, timeout: Math.max(1, end - performance.now()) });
  /** Until no more of it is written. */
  const stalled = (taken: { bytes: number }) => {
    let seen = -1;
    return until(() => {
      const still = taken.bytes > 0 && taken.bytes === seen;
      seen = taken.bytes;
      return still;
    }, 250).toBe(true);
  };
  const asked: ServerResponse[] = [];
  const answers: ServerResponse[] = [];
  const errors: string[] = [];
  const upstream = await own.listen((incoming, response) => {
    asked.push(response);
    incoming.resume().on('end', () => answer(response));
  });
  const relay = holding(upstream, how);
  own.later(async () => relay.close());
  const server = createServer({ highWaterMark }, (incoming, response) => {
    answers.push(response);
    seen(response);
    relay.listener(incoming, response);
  }).listen(0, '127.0.0.1');
  own.later(async () => {
    const closed = new Promise((done) => server.close(done));
    server.closeAllConnections();
    await closed;
  });
  await once(server, 'listening', { signal });
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const post = (body = BODY) => {
    const outgoing = request(`${origin}/query`, { method: 'POST', agent: false });
    outgoing.on('error', (error: NodeJS.ErrnoException) => errors.push(error.code ?? ''));
    outgoing.end(body);
    return outgoing;
  };
  /** An answer read as it comes. */
  const reading = async (outgoing: ReturnType<typeof post>) => {
    const [response] = (await once(outgoing, 'response', { signal })) as [IncomingMessage];
    const got = { text: '', ended: false, response };
    response.setEncoding('utf8').on('data', (part) => {
      got.text += part;
    });
    response.on('end', () => {
      got.ended = true;
    });
    return got;
  };
  return { relay, asked, answers, errors, post, reading, signal, until, stalled };
}

it('holds a whole body back when no line may pass', async () => {
  await closing(async (own) => {
    let calls: unknown[][] = [];
    const { relay, errors, post, reading, until } = await between(
      own,
      { lines: 0 },
      (response) => response.end('whole\n'),
      undefined,
      (response) => {
        const spy = vi.spyOn(response, 'write');
        calls = spy.mock.calls;
        own.later(async () => spy.mockRestore());
      },
    );
    // The headers come while the body is held, and nothing of the body is written.
    const got = await reading(post());
    await until(() => relay.held()).toEqual(['h']);
    expect(calls.filter(([part]) => (part as Buffer).length > 0)).toEqual([]);
    expect(got.text).toBe('');
    relay.release('h');
    await until(() => [got.text, got.ended]).toEqual(['whole\n', true]);
    expect(errors).toEqual([]);
  }, onTestFinished);
});

it('does not let the end pass what is held, when both came in one piece', async () => {
  await closing(async (own) => {
    const { relay, answers, errors, post, reading, signal, until } = await between(
      own,
      { lines: 2 },
      (response) => response.end('header\nrow\nterminal\n'),
    );
    const got = await reading(post());
    await until(() => [got.text, relay.held()]).toEqual(['header\nrow\n', ['h']]);
    // Another request and its answer: whatever the first one had to send has been sent.
    await (await reading(post())).response.toArray({ signal });
    expect([got.text, got.ended]).toEqual(['header\nrow\n', false]);
    relay.release('h');
    await until(() => [got.text, got.ended]).toEqual(['header\nrow\nterminal\n', true]);
    // A connection that ended with its answer has not left it.
    await until(() => answers[0]?.destroyed).toBe(true);
    expect([relay.left('h'), errors]).toEqual([false, []]);
  }, onTestFinished);
});

it('passes on so many bytes of an answer that it reads whole, and never ends it', async () => {
  await closing(async (own) => {
    const { relay, asked, errors, post, reading, signal, until } = await between(
      own,
      { lines: 9 },
      (response) => (asked.length === 1 ? response.write('01') : response.end()),
    );
    // What the next answers get is what was said last.
    relay.arm(1, { bytes: 4 });
    const outgoing = post();
    const got = await reading(outgoing);
    await until(() => [got.text, relay.held()]).toEqual(['01', ['h']]);
    expect(relay.upstream('h')).toBeUndefined();
    asked[0]?.end('23456\n');
    await until(() => relay.upstream('h')).toEqual({ status: 200, body: '0123456\n' });
    // Another request and its answer: whatever the first one had to send has been sent.
    await (await reading(post())).response.toArray({ signal });
    expect([got.text, got.ended, relay.left('h'), relay.held()]).toEqual([
      '0123',
      false,
      false,
      ['h'],
    ]);
    outgoing.destroy();
    await until(() => [relay.left('h'), relay.held()]).toEqual([true, []]);
    expect(errors).toEqual([]);
  }, onTestFinished);
});

it('gives a silent answer nothing, not even its headers', async () => {
  await closing(async (own) => {
    const { relay, errors, post, reading, signal, until } = await between(
      own,
      { silent: true },
      (response) => response.end('whole\n'),
    );
    const outgoing = post();
    let answered = false;
    outgoing.on('response', () => {
      answered = true;
    });
    await until(() => relay.upstream('h')).toEqual({ status: 200, body: 'whole\n' });
    // Another request and its answer: whatever the first one had to send has been sent.
    await (await reading(post())).response.toArray({ signal });
    expect([answered, relay.left('h'), relay.held()]).toEqual([false, false, ['h']]);
    outgoing.destroy();
    // The relay sees the connection close, and this side its own error: neither waits for the other.
    await until(() => [relay.left('h'), relay.held(), errors]).toEqual([true, [], ['ECONNRESET']]);
  }, onTestFinished);
});

it.each<[string, Holding, string, string]>([
  ['as many bytes as it has', { bytes: 4 }, '0123', '0123'],
  ['no byte', { bytes: 0 }, '0123', ''],
  ['as many lines as it has', { lines: 1 }, '012\n', '012\n'],
])('keeps an answer of announced length unfinished, cut after %s', async (_, how, body, passed) => {
  await closing(async (own) => {
    // Ended in one piece and with no headers of its own: its length is announced.
    const { relay, errors, post, reading, signal, until } = await between(own, how, (response) =>
      response.end(body),
    );
    // The headers come, whatever of the body does.
    const got = await reading(post());
    await until(() => [got.text, relay.held()]).toEqual([passed, ['h']]);
    // Another request and its answer: whatever the first one had to send has been sent.
    const other = (await reading(post())).response;
    await other.toArray({ signal });
    expect(other.headers['content-length']).toBe(`${body.length}`);
    expect(got.response.headers['content-length']).toBeUndefined();
    // Unfinished because it is held: an answer that was broken off would be unfinished too.
    expect([relay.held(), relay.left('h')]).toEqual([['h'], false]);
    expect([got.text, got.ended, got.response.complete, errors]).toEqual([
      passed,
      false,
      false,
      [],
    ]);
  }, onTestFinished);
});

it('reads no faster than the browser takes, and passes on the rest when released', async () => {
  await closing(async (own) => {
    let taken = { bytes: 0 };
    const { relay, errors, post, signal, until, stalled } = await between(
      own,
      { lines: 3 },
      (response) => {
        response.write('1\n2\n');
        taken = pump(response);
      },
    );
    const outgoing = post();
    const [response] = (await once(outgoing, 'response', { signal })) as [IncomingMessage];
    response.pause();
    await stalled(taken);
    expect(taken.bytes).toBeLessThan(TOTAL / 2);
    let size = 0;
    let tail = '';
    response.on('data', (part: Buffer) => {
      size += part.length;
      tail = `${tail}${part.subarray(-8)}`.slice(-4);
    });
    response.resume();
    // The third line is the long one: everything up to its newline, and no more.
    await until(() => size).toBe(4 + TOTAL + 1);
    expect([relay.held(), response.complete]).toEqual([['h'], false]);
    relay.release('h');
    await once(response, 'end', { signal });
    expect([size, tail.endsWith('\n4\n'), errors]).toEqual([4 + TOTAL + 3, true, []]);
  }, onTestFinished);
});

it('lets a buffer that has emptied lift no hold', async () => {
  await closing(async (own) => {
    // Every write of the relay fills its buffer, which is then emptied.
    const { relay, asked, errors, post, reading, until } = await between(
      own,
      { lines: 2 },
      (response) => response.write('1\n2\n3\n'),
      1,
    );
    const got = await reading(post());
    await until(() => [got.text, relay.held()]).toEqual(['1\n2\n', ['h']]);
    asked[0]?.end('4\n');
    // Another request and its answer: what the relay would read of the first, it has read.
    await reading(post());
    relay.release('h');
    await until(() => [got.text, got.ended]).toEqual(['1\n2\n3\n4\n', true]);
    expect(errors).toEqual([]);
  }, onTestFinished);
});

it.each([true, false].flatMap((keep) => [true, false].map((released) => ({ released, keep }))))(
  'reads no more once the browser left: released $released, keep $keep',
  async (order) => {
    await closing(async (own) => {
      const { released, keep } = order;
      const { relay, asked, answers, errors, post, reading, until, stalled } = await between(
        own,
        { lines: 2, keep },
        released ? (response) => response.write('1\n2\n3\n') : undefined,
      );
      const outgoing = post();
      // Listening from the start: the answer may come before anything else is looked at.
      const answered = released ? reading(outgoing) : undefined;
      await until(() => asked[0]?.req.complete).toBe(true);
      if (answered) {
        const got = await answered;
        await until(() => relay.held()).toEqual(['h']);
        relay.release('h');
        await until(() => got.text).toBe('1\n2\n3\n');
      }
      outgoing.destroy();
      await until(() => answers[0]?.destroyed).toBe(true);
      const upstream = asked[0] as ServerResponse;
      if (keep) {
        // Far more than the buffers hold: all of it is written only if the relay reads on.
        const taken = pump(upstream);
        await until(() => relay.open('h')).toBe(true);
        await stalled(taken);
        expect(taken.bytes).toBeLessThan(TOTAL / 2);
        expect([upstream.destroyed, relay.held()]).toEqual([false, []]);
        relay.close();
      }
      await until(() => upstream.destroyed).toBe(true);
      // Only a request with no answer yet fails when the browser gives it up.
      expect(errors).toEqual(released ? [] : ['ECONNRESET']);
    }, onTestFinished);
  },
);

it('closes a request that has no answer yet, though the browser left it', async () => {
  await closing(async (own) => {
    const { relay, asked, post, until } = await between(own, { lines: 2, keep: true });
    const outgoing = post();
    await until(() => asked.length).toBe(1);
    outgoing.destroy();
    // Seen by the relay once it has taken another request whole.
    post();
    await until(() => asked.length).toBe(2);
    expect(asked[0]?.destroyed).toBe(false);
    relay.close();
    await until(() => asked.map((response) => response.destroyed)).toEqual([true, true]);
  }, onTestFinished);
});

it('ends a request whose body is no statement, and goes on', async () => {
  await closing(async (own) => {
    const { relay, errors, post, reading, until } = await between(
      own,
      { lines: 2, count: 2 },
      (response) => response.end('a\nb\nc\n'),
    );
    post('not a statement');
    await until(() => errors).toEqual(['ECONNRESET']);
    expect(relay.held()).toEqual([]);
    const got = await reading(post());
    await until(() => [got.text, relay.held()]).toEqual(['a\nb\n', ['h']]);
    expect(errors).toEqual(['ECONNRESET']);
  }, onTestFinished);
});
