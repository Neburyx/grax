import { once } from 'node:events';
import {
  createServer,
  type IncomingMessage,
  type RequestListener,
  request,
  type Server,
  type ServerResponse,
} from 'node:http';
import { type AddressInfo, connect, createServer as createTcp, type Socket } from 'node:net';
import { text } from 'node:stream/consumers';
import { afterEach, describe, expect, it, onTestFinished } from 'vitest';
import { guard } from '../guard.ts';

const servers: Server[] = [];
afterEach(async () => {
  for (const server of servers.splice(0)) {
    server.closeAllConnections();
    await new Promise((done) => server.close(done));
  }
});

async function listen(listener: RequestListener, idle = 200): Promise<number> {
  const server = createServer(listener);
  // Many cases end when the server closes an idle connection, so its limit is set short.
  server.keepAliveTimeout = idle;
  server.keepAliveTimeoutBuffer = 0;
  servers.push(server);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return (server.address() as AddressInfo).port;
}

/** A guarded server before an upstream that records what reaches it. */
async function guarded(
  answer: (request: IncomingMessage, response: ServerResponse) => void,
  idle?: number,
) {
  const seen: IncomingMessage[] = [];
  const upstream = await listen((incoming, response) => {
    seen.push(incoming);
    answer(incoming, response);
  });
  const judged = guard(new URL(`http://127.0.0.1:${upstream}`));
  const port = await listen((incoming, response) => {
    judged(incoming, response, () => response.end('local'));
  }, idle);
  return { port, seen, upstream };
}

const sent = (port: number) => ({
  Origin: `http://127.0.0.1:${port}`,
  'Sec-Fetch-Site': 'same-origin',
  'Content-Type': 'application/json',
});

function query(port: number, headers: Record<string, string> = {}) {
  return request({
    port,
    host: '127.0.0.1',
    method: 'POST',
    path: '/query',
    headers: { ...sent(port), ...headers },
    agent: false,
  });
}

async function answerTo(outgoing: ReturnType<typeof request>): Promise<IncomingMessage> {
  const [response] = (await once(outgoing, 'response')) as [IncomingMessage];
  return response;
}

/** Writes these bytes and returns all that comes back before the server closes the connection. */
async function raw(port: number, ...lines: string[]): Promise<string> {
  const socket = connect(port, '127.0.0.1');
  socket.write(lines.join('\r\n'));
  return text(socket);
}

const head = (port: number, ...more: string[]) => [
  'POST /query HTTP/1.1',
  `Host: 127.0.0.1:${port}`,
  `Origin: http://127.0.0.1:${port}`,
  'Sec-Fetch-Site: same-origin',
  'Content-Type: application/json',
  ...more,
];

const ok = (incoming: IncomingMessage, response: ServerResponse) => {
  incoming.resume().on('end', () => response.end('{}'));
};

describe('forwarder', { timeout: 30_000 }, () => {
  it('passes on the body and only the listed headers, both ways', async () => {
    let body = '';
    const { port, seen, upstream } = await guarded(async (incoming, response) => {
      body = await text(incoming);
      response.writeHead(409, {
        'Content-Type': 'application/json',
        'X-Request-Id': '7',
        'X-Content-Type-Options': 'nosniff',
        'Cross-Origin-Resource-Policy': 'same-site',
        'Set-Cookie': 'a=b',
        'Access-Control-Allow-Origin': '*',
        'Keep-Alive': 'timeout=9',
        'Proxy-Authenticate': 'Basic',
      });
      response.end('{"a":1}');
    });
    const outgoing = query(port, { Cookie: 'c=d', Referer: 'http://x/', 'X-Other': '1' });
    outgoing.end('{"q":1}');
    const response = await answerTo(outgoing);
    expect([response.statusCode, await text(response)]).toEqual([409, '{"a":1}']);
    expect(body).toBe('{"q":1}');
    expect(Object.keys(seen[0]?.headers ?? {}).sort()).toEqual(
      ['connection', 'content-length', 'content-type', 'host'].sort(),
    );
    expect(seen[0]?.headers.host).toBe(`127.0.0.1:${upstream}`);
    expect(response.headers['x-request-id']).toBe('7');
    // The upstream's own value, not one the guard would give a refusal.
    expect(response.headers['x-content-type-options']).toBe('nosniff');
    expect(response.headers['cross-origin-resource-policy']).toBe('same-site');
    for (const name of ['set-cookie', 'access-control-allow-origin', 'proxy-authenticate']) {
      expect(response.headers[name]).toBeUndefined();
    }
    expect(response.headers['keep-alive']).not.toBe('timeout=9');
  });

  it('keeps a refused request from the upstream and closes its connection', async () => {
    const { port, seen } = await guarded(ok);
    // The body announced is never sent: the server must not wait for it.
    const crossSite = await raw(
      port,
      'POST /query HTTP/1.1',
      `Host: 127.0.0.1:${port}`,
      'Origin: http://evil.example',
      'Sec-Fetch-Site: cross-site',
      'Content-Type: text/plain',
      'Content-Length: 1000',
      '',
      '',
    );
    expect(crossSite).toMatch(/^HTTP\/1\.1 403 /);
    expect(crossSite).not.toMatch(/access-control/i);
    const rebound = await raw(port, 'GET /health HTTP/1.1', 'Host: evil.example', '', '');
    expect(rebound).toMatch(/^HTTP\/1\.1 403 /);
    const twice = head(port, `Host: 127.0.0.1:${port}`, 'Content-Length: 0', '', '');
    expect(await raw(port, ...twice)).toMatch(/^HTTP\/1\.1 403 /);
    const both = head(port, 'Content-Length: 1', 'Transfer-Encoding: chunked', '', '');
    expect(await raw(port, ...both)).toMatch(/^HTTP\/1\.1 400 /);
    expect(seen).toHaveLength(0);
  });

  it('forwards a cancel with its body and listed headers, and neither a refused one', async () => {
    let body = '';
    const { port, seen } = await guarded(async (incoming, response) => {
      body = await text(incoming);
      response.end('{}');
    });
    const cancel = (method: string, headers: Record<string, string>) =>
      request({ port, host: '127.0.0.1', method, path: '/query/cancel', headers, agent: false });
    const outgoing = cancel('POST', { ...sent(port), Cookie: 'c=d' });
    outgoing.end('{"handle":"h"}');
    expect((await answerTo(outgoing)).statusCode).toBe(200);
    expect(body).toBe('{"handle":"h"}');
    expect([seen[0]?.url, seen[0]?.method]).toEqual(['/query/cancel', 'POST']);
    expect(Object.keys(seen[0]?.headers ?? {}).sort()).toEqual(
      ['connection', 'content-length', 'content-type', 'host'].sort(),
    );
    for (const [method, headers, status] of [
      ['POST', { ...sent(port), Origin: 'http://evil.example' }, 403],
      ['OPTIONS', sent(port), 405],
    ] as const) {
      const refused = cancel(method, headers);
      refused.end();
      expect((await answerTo(refused)).statusCode).toBe(status);
    }
    expect(seen).toHaveLength(1);
  });

  it('sends a DELETE on with its body framed by its length, and only the listed headers', async () => {
    const got: { method?: string; url?: string; headers: string[]; body: string }[] = [];
    const { port } = await guarded(async (incoming, response) => {
      const { method, url, headers } = incoming;
      got.push({ method, url, headers: Object.keys(headers).sort(), body: await text(incoming) });
      response.end('{}');
    });
    const ask = async (method: string, path: string, headers: object, body?: string) => {
      const options = { port, host: '127.0.0.1', method, path, agent: false };
      const outgoing = request({ ...options, headers: { ...headers } });
      outgoing.end(body);
      const response = await answerTo(outgoing);
      response.resume();
      return response.statusCode;
    };
    const change = { ...sent(port), Cookie: 'c=d', 'Content-Length': '7' };
    expect(await ask('DELETE', '/indexes', change, '{"a":1}')).toBe(200);
    // What describes a body does not go with a read.
    expect(await ask('GET', '/index-jobs/3', sent(port))).toBe(200);
    expect(await ask('DELETE', '/indexes', sent(port))).toBe(411);
    expect(await ask('DELETE', '/indexes', { ...change, Origin: 'null' }, '{"a":1}')).toBe(403);
    expect(got).toEqual([
      {
        method: 'DELETE',
        url: '/indexes',
        headers: ['connection', 'content-length', 'content-type', 'host'],
        body: '{"a":1}',
      },
      { method: 'GET', url: '/index-jobs/3', headers: ['connection', 'host'], body: '' },
    ]);
  });

  it('answers an expected continue, and forwards no expectation', async () => {
    const { port, seen } = await guarded(ok);
    const expecting = ['Expect: 100-continue', 'Connection: close', 'Content-Length: 2', '', '{}'];
    const accepted = await raw(port, ...head(port, ...expecting));
    expect(accepted).toMatch(/^HTTP\/1\.1 100 Continue\r\n\r\nHTTP\/1\.1 200 /);
    expect(seen[0]?.headers.expect).toBeUndefined();
    const refused = head(port, ...expecting).map((line) => line.replace('application/', 'text/'));
    expect(await raw(port, ...refused)).toMatch(/^HTTP\/1\.1 100 [\s\S]*HTTP\/1\.1 415 /);
    expect(seen).toHaveLength(1);
  });

  it('forwards no upgrade and no tunnel', async () => {
    const { port, seen } = await guarded(ok);
    const upgrade = await raw(
      port,
      'GET /health HTTP/1.1',
      `Host: 127.0.0.1:${port}`,
      'Connection: Upgrade, close',
      'Upgrade: websocket',
      '',
      '',
    );
    // With no listener for upgrades Node judges it as any request: here, with no fetch site.
    expect(upgrade).toMatch(/^HTTP\/1\.1 403 /);
    const itself = `CONNECT 127.0.0.1:${port} HTTP/1.1`;
    expect(await raw(port, itself, 'Host: a', '', '')).toBe('');
    expect(seen).toHaveLength(0);
  });

  it.each([
    ['chunks', 'Transfer-Encoding: chunked', ['5', 'POST ', '0', '', '']],
    ['a length', 'Content-Length: 5', ['POST ']],
  ])('gives a GET no body, framed by %s, to the upstream', async (_, framing, body) => {
    // The bytes themselves are read: an HTTP server would hide what follows a request that closes.
    let got = '';
    let ended = () => {};
    const closed = new Promise<void>((done) => {
      ended = done;
    });
    const taken: Socket[] = [];
    const upstream = createTcp((socket) => {
      taken.push(socket);
      socket.on('data', (part) => {
        got += part;
        socket.end('HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n');
      });
      socket.on('close', ended);
    }).listen(0, '127.0.0.1');
    onTestFinished(async () => {
      for (const socket of taken) socket.destroy();
      await new Promise((done) => upstream.close(done));
    });
    await once(upstream, 'listening');
    const judged = guard(new URL(`http://127.0.0.1:${(upstream.address() as AddressInfo).port}`));
    const port = await listen((incoming, response) => judged(incoming, response, () => {}));
    await raw(
      port,
      'GET /health HTTP/1.1',
      `Host: 127.0.0.1:${port}`,
      'Sec-Fetch-Site: same-origin',
      'Connection: close',
      framing,
      '',
      ...body,
    );
    await closed;
    expect(got).toMatch(/^GET \/health [\s\S]*\r\n\r\n$/);
    expect(got).not.toMatch(/POST|content-length|transfer-encoding/i);
  });

  it('streams both ways', async () => {
    let finish = () => {};
    const { port } = await guarded((incoming, response) => {
      // The first piece of the request is answered while the rest is still to come.
      incoming.once('data', (first) => response.write(first));
      incoming.on('end', () => {
        finish = () => response.end('last');
        response.write('ended');
      });
    });
    const outgoing = query(port);
    outgoing.write('first');
    const response = await answerTo(outgoing);
    const pieces = response[Symbol.asyncIterator]();
    expect(String((await pieces.next()).value)).toBe('first');
    outgoing.end();
    expect(String((await pieces.next()).value)).toBe('ended');
    finish();
    expect(String((await pieces.next()).value)).toBe('last');
  });

  // With the upstream silent, and with its headers sent and no body yet.
  it.each([false, true])(
    'closes the upstream request when the browser leaves (answered: %s)',
    async (answers) => {
      let arrived = (_: Promise<unknown>) => {};
      const reached = new Promise<{ closed: Promise<unknown> }>((done) => {
        arrived = (closed) => done({ closed });
      });
      const { port } = await guarded((_, response) => {
        arrived(once(response, 'close'));
        if (answers) response.flushHeaders();
      });
      const outgoing = query(port).on('error', () => {});
      outgoing.end('{}');
      const { closed } = await reached;
      if (answers) await answerTo(outgoing);
      outgoing.destroy();
      await closed;
    },
  );

  it('breaks the response off when the upstream dies in the middle of it', async () => {
    let cut = () => {};
    const { port } = await guarded((_, response) => {
      response.write('start');
      cut = () => response.destroy();
    });
    const outgoing = query(port);
    outgoing.end('{}');
    const response = await answerTo(outgoing);
    await once(response, 'data');
    const rest = text(response);
    cut();
    await expect(rest).rejects.toThrow();
    expect(response.complete).toBe(false);
  });

  it('answers 502 for an upstream that fails before it answers, and closes', async () => {
    const { port } = await guarded((incoming) => incoming.socket.destroy());
    const answer = await raw(port, ...head(port, 'Content-Length: 1000', '', ''));
    expect(answer).toMatch(/^HTTP\/1\.1 502 /);
  });

  it('sends the headers upstream while no byte of the body has come', async () => {
    let arrived = () => {};
    const reached = new Promise<void>((done) => {
      arrived = done;
    });
    const { port } = await guarded(() => arrived());
    const outgoing = query(port, { 'Content-Length': '10' }).on('error', () => {});
    outgoing.flushHeaders();
    await reached;
    outgoing.destroy();
  });

  // Idle for this long ends a connection; a loaded machine must not be taken for idle.
  const SENDING = 5_000;

  // The answer comes on the first piece; the sender goes on to the end of what it announced.
  const sending = (port: number, ...more: string[]) => {
    const size = 16 * 1024 * 1024;
    const body = [...head(port, ...more, `Content-Length: ${size}`), '', 'x'.repeat(size)];
    return raw(port, ...body);
  };

  it('gets an early answer to a sender still sending, and ends both sockets', async () => {
    let upstreamEnded: Promise<unknown> | undefined;
    const { port } = await guarded((incoming, response) => {
      upstreamEnded = new Promise((done) => incoming.socket.once('close', done));
      // Open after its answer: the upstream does not end while the body is still arriving.
      incoming.once('data', () =>
        response.writeHead(413, { connection: 'keep-alive' }).end('full'),
      );
    }, SENDING);
    expect(await sending(port)).toMatch(/^HTTP\/1\.1 413 [\s\S]*full/);
    await upstreamEnded;
  });

  it('gets a 502 to a sender still sending, when the upstream resets', async () => {
    const { port } = await guarded((incoming) => {
      incoming.once('data', () => incoming.socket.resetAndDestroy());
    }, SENDING);
    expect(await sending(port)).toMatch(/^HTTP\/1\.1 502 /);
  });

  it('gets a refusal to a sender still sending', async () => {
    const { port, seen } = await guarded(ok, SENDING);
    expect(await sending(port, `Origin: http://127.0.0.1:${port}`)).toMatch(/^HTTP\/1\.1 403 /);
    expect(seen).toHaveLength(0);
  });

  it.each([
    [403, { Origin: 'http://evil.example' }, 'POST', '/query'],
    [405, {}, 'DELETE', '/query'],
    [415, { 'Content-Type': 'text/plain' }, 'POST', '/query'],
    [502, {}, 'POST', '/query'],
  ])(
    'says of its own %i what the server says of every answer',
    async (status, more, method, path) => {
      const { port } = await guarded((incoming) => incoming.socket.destroy());
      const headers = { ...sent(port), ...more };
      const outgoing = request({ port, host: '127.0.0.1', method, path, headers, agent: false });
      outgoing.end('{}');
      const response = await answerTo(outgoing);
      expect([
        response.statusCode,
        response.headers['x-content-type-options'],
        response.headers['cross-origin-resource-policy'],
      ]).toEqual([status, 'nosniff', 'same-origin']);
      response.resume();
    },
  );

  it('serves the rest itself', async () => {
    const { port, seen } = await guarded(ok);
    const outgoing = request({
      port,
      host: '127.0.0.1',
      path: '/health?x',
      headers: { 'Sec-Fetch-Site': 'same-origin' },
      agent: false,
    }).end();
    expect(await text(await answerTo(outgoing))).toBe('local');
    expect(seen).toHaveLength(0);
  });
});
