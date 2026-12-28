import { once } from 'node:events';
import { Agent, type IncomingMessage, request } from 'node:http';
import { connect } from 'node:net';
import { expect, it, onTestFinished } from 'vitest';
import { closing, type Own } from '../../e2e/closing.ts';
import { resendProxy } from '../../e2e/resend-proxy.ts';

/** A server that says what it got, the proxy before it, and a client that keeps its connections. */
async function rig(own: Own) {
  const got: string[] = [];
  const upstream = await own.listen((incoming, response) => {
    const parts: Buffer[] = [];
    incoming.on('data', (part: Buffer) => parts.push(part));
    incoming.on('end', () => {
      const { host, origin } = incoming.headers;
      got.push(`${incoming.url} ${host} ${origin} ${Buffer.concat(parts)}`);
      response.end('answer');
    });
  });
  const proxy = await resendProxy(upstream);
  own.later(() => proxy.close());
  const agent = new Agent({ keepAlive: true });
  own.later(async () => agent.destroy());
  const ask = (path: string, handle = 'h', signal?: AbortSignal) => {
    const outgoing = request(`${proxy.origin}${path}`, {
      method: 'POST',
      agent,
      headers: { origin: proxy.origin },
      ...(signal && { signal }),
    });
    const ended = (async () => {
      const [response] = (await once(outgoing, 'response')) as [IncomingMessage];
      let text = '';
      for await (const part of response) text += part;
      return { text, connection: response.headers.connection, reused: outgoing.reusedSocket };
    })().catch((error: NodeJS.ErrnoException) => ({
      failed: error.code ?? error.name,
      reused: outgoing.reusedSocket,
    }));
    outgoing.end(JSON.stringify({ query_handle: handle }));
    return ended;
  };
  return { got, upstream, proxy, ask };
}

it('passes on under the name of the server behind, and keeps a statement’s connection', async () => {
  await closing(async (own) => {
    const { got, upstream, proxy, ask } = await rig(own);
    expect(await ask('/query', 'one')).toMatchObject({ text: 'answer', reused: false });
    expect(await ask('/query', 'two')).toMatchObject({ text: 'answer', reused: true });
    const host = new URL(upstream).host;
    expect(got[0]).toBe(`/query ${host} ${upstream} {"query_handle":"one"}`);
    expect(proxy.statements).toEqual(
      ['one', 'two'].map((handle, at) => ({
        connection: 1,
        ordinal: at + 1,
        handle,
        answer: { status: 200, body: 'answer' },
      })),
    );
    // Any other answer is the last of its connection.
    expect(await ask('/health')).toMatchObject({ connection: 'close', reused: true });
    expect(await ask('/query')).toMatchObject({ reused: false });
  }, onTestFinished);
});

it('resets a dropped statement before the server behind has any of it', async () => {
  await closing(async (own) => {
    const { got, proxy, ask } = await rig(own);
    await ask('/query', 'warm');
    proxy.plan('drop');
    expect(await ask('/query', 'lost')).toEqual({ failed: 'ECONNRESET', reused: true });
    expect(got).toHaveLength(1);
    expect(proxy.statements.map(({ handle, answer }) => [handle, answer?.status])).toEqual([
      ['warm', 200],
      ['lost', undefined],
    ]);
  }, onTestFinished);
});

it('keeps back the answer of a held statement, and resets when told', async () => {
  await closing(async (own) => {
    const { got, proxy } = await rig(own);
    proxy.plan('hold');
    // A bare socket: it tells a reset, which a browser answers by sending again, from a clean end.
    const client = connect(Number(new URL(proxy.origin).port), '127.0.0.1');
    own.later(async () => client.destroy());
    const heard: string[] = [];
    client.on('data', () => heard.push('data'));
    client.on('end', () => heard.push('end'));
    client.on('error', (error: NodeJS.ErrnoException) => heard.push(error.code ?? ''));
    const closed = once(client, 'close').catch(() => {});
    const body = JSON.stringify({ query_handle: 'kept' });
    const head = `POST /query HTTP/1.1\r\nHost: proxy\r\nContent-Length: ${body.length}\r\n`;
    client.write(`${head}\r\n${body}`);
    const held = await proxy.held(0);
    await held.answered;
    expect([got.length, held.statement.answer]).toEqual([1, { status: 200, body: 'answer' }]);
    expect(heard).toEqual([]);
    held.reset();
    await held.left;
    await closed;
    expect(heard).toEqual(['ECONNRESET']);
  }, onTestFinished);
});

it('says when the client has left a held statement', async () => {
  await closing(async (own) => {
    const { proxy, ask } = await rig(own);
    proxy.plan('hold');
    const leaving = new AbortController();
    const asked = ask('/query', 'kept', leaving.signal);
    const held = await proxy.held(0);
    await held.answered;
    leaving.abort();
    await held.left;
    expect(await asked).toMatchObject({ failed: 'ABORT_ERR' });
  }, onTestFinished);
});

it('keeps a change to the indexes apart: its body whole, its connection kept, and reset as told', async () => {
  await closing(async (own) => {
    const got: string[] = [];
    const upstream = await own.listen((incoming, response) => {
      const parts: Buffer[] = [];
      incoming.on('data', (part: Buffer) => parts.push(part));
      incoming.on('end', () => {
        const { 'content-length': length } = incoming.headers;
        got.push(`${incoming.method} ${length} ${Buffer.concat(parts)}`);
        response.end('answer');
      });
    });
    const proxy = await resendProxy(upstream);
    own.later(() => proxy.close());
    const agent = new Agent({ keepAlive: true });
    own.later(async () => agent.destroy());
    const ask = async (method: string, body = '') => {
      const outgoing = request(`${proxy.origin}/indexes`, {
        method,
        agent,
        headers: { 'content-length': body.length },
      });
      outgoing.end(body);
      try {
        const [response] = (await once(outgoing, 'response')) as [IncomingMessage];
        response.resume();
        await once(response, 'end');
        return { reused: outgoing.reusedSocket };
      } catch (error) {
        return { failed: (error as NodeJS.ErrnoException).code };
      }
    };
    proxy.plan('pass', 'drop');
    expect(await ask('GET')).toEqual({ reused: false });
    expect(await ask('DELETE', 'one')).toEqual({ reused: false });
    expect(await ask('DELETE', 'two')).toEqual({ failed: 'ECONNRESET' });
    // The read took nothing of the plan and is no change.
    expect(got).toEqual(['GET undefined ', 'DELETE 3 one']);
    expect(proxy.changes.map(({ method, body, ordinal }) => [method, body, ordinal])).toEqual([
      ['DELETE', 'one', 1],
      ['DELETE', 'two', 2],
    ]);
    expect(proxy.statements).toEqual([]);
  }, onTestFinished);
});
