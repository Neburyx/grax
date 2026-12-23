import { once } from 'node:events';
import { type IncomingMessage, request } from 'node:http';
import { expect, it, onTestFinished } from 'vitest';
import { closing } from '../../e2e/closing.ts';
import { type Forwarding, forwarder } from '../../e2e/occupy.ts';

const BODY = '{"query_handle":"h","requested_deadline":{"timeout_ms":20000}}';

/** A forwarder before a server that announces the length of its answer, and one request to it. */
async function through(how: Forwarding, finished = true) {
  return closing(async (own) => {
    const signal = AbortSignal.timeout(10_000);
    const got: string[] = [];
    const upstream = await own.listen((incoming, response) => {
      const parts: Buffer[] = [];
      incoming.on('data', (part: Buffer) => parts.push(part));
      incoming.on('end', () => {
        got.push(`${incoming.headers['content-length']} ${Buffer.concat(parts)}`);
        if (finished) return void response.end('0123456789');
        response.writeHead(200, { 'Content-Length': 10 }).write('01234', () => response.destroy());
      });
    });
    const between = forwarder(upstream, how);
    own.later(async () => between.close());
    const origin = await own.listen(between.listener);
    const ask = async () => {
      const outgoing = request(`${origin}/query`, { method: 'POST', agent: false, signal });
      const failed: string[] = [];
      outgoing.on('error', (error: NodeJS.ErrnoException) => failed.push(error.code ?? ''));
      outgoing.end(BODY);
      const answered = await once(outgoing, 'response', { signal }).catch(() => undefined);
      if (!answered) return { failed };
      const [response] = answered as [IncomingMessage];
      let text = '';
      response.on('data', (part) => {
        text += part;
      });
      response.on('error', () => {});
      // Closed however it ends, broken off too. One that only stands still fails here, so that it
      // cannot pass for one that was broken off.
      await new Promise((done, failed) => {
        response.on('close', done);
        signal.addEventListener('abort', () => failed(signal.reason));
      });
      const length = response.headers['content-length'];
      return { status: response.statusCode, length, text, complete: response.complete };
    };
    const first = await ask();
    const second = await ask();
    return { first, second, got, replaced: between.replaced(), kept: between.answer('h') };
  }, onTestFinished);
}

const WHOLE = { status: 200, length: '10', text: '0123456789', complete: true };

it('passes a request and its answer whole, and keeps the answer', async () => {
  const { first, second, got, replaced, kept } = await through({});
  expect([first, second]).toStrictEqual([WHOLE, WHOLE]);
  expect(got).toEqual([`${BODY.length} ${BODY}`, `${BODY.length} ${BODY}`]);
  expect([replaced, kept]).toStrictEqual([0, { status: 200, body: '0123456789' }]);
});

it('replaces a text of the request, and says how often', async () => {
  const { first, got, replaced } = await through({
    replace: ['"timeout_ms":20000', '"timeout_ms":8000'],
  });
  const changed = BODY.replace('20000', '8000');
  expect(first).toStrictEqual(WHOLE);
  expect(got[0]).toBe(`${changed.length} ${changed}`);
  expect(replaced).toBe(2);
});

it.each([4, 10])('breaks the first answer off after %d bytes, and no later one', async (at) => {
  const { first, second, kept } = await through({ breakAt: at });
  const text = '0123456789'.slice(0, at);
  // Every byte may have come, and still it is not whole.
  expect(first).toStrictEqual({ status: 200, length: undefined, text, complete: false });
  expect(second).toStrictEqual(WHOLE);
  expect(kept).toStrictEqual({ status: 200, body: '0123456789' });
});

it('breaks off what the server does not finish', async () => {
  const { first, got, kept } = await through({}, false);
  expect([first, kept]).toStrictEqual([{ failed: ['ECONNRESET'] }, undefined]);
  // Broken off after the server was asked, not before.
  expect(got).toHaveLength(2);
});
