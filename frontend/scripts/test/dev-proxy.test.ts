import { once } from 'node:events';
import { createServer as createHttp, request } from 'node:http';
import { type AddressInfo, connect } from 'node:net';
import { join } from 'node:path';
import { text } from 'node:stream/consumers';
import { createServer, resolveConfig, type ViteDevServer } from 'vite';
import { afterAll, beforeAll, describe, expect, it, onTestFinished } from 'vitest';
import { devProxy } from '../dev-proxy.ts';
import { WORKSPACE } from '../repository.ts';

const seen: (string | undefined)[][] = [];
const upstream = createHttp((incoming, response) => {
  seen.push([incoming.method, incoming.url, incoming.headers.origin]);
  incoming.resume().on('end', () => response.end('upstream'));
});
let server: ViteDevServer | undefined;
let port = 0;

const settings = (host?: string) => ({
  configFile: false as const,
  root: join(WORKSPACE, 'apps/browser'),
  cacheDir: join(WORKSPACE, 'node_modules/.vite-proxy-test'),
  logLevel: 'silent' as const,
  optimizeDeps: { noDiscovery: true },
  plugins: [devProxy(`http://127.0.0.1:${(upstream.address() as AddressInfo).port}`)],
  server: { port: 0, host },
});

beforeAll(async () => {
  upstream.listen(0, '127.0.0.1');
  await once(upstream, 'listening');
  server = await createServer(settings());
  await server.listen();
  port = (server.httpServer?.address() as AddressInfo | undefined)?.port ?? 0;
}, 60_000);

afterAll(async () => {
  await server?.close();
  upstream.closeAllConnections();
  await new Promise((done) => upstream.close(done));
});

async function ask(method: string, path: string, headers: Record<string, string> = {}) {
  const outgoing = request({ port, host: '127.0.0.1', method, path, headers, agent: false }).end();
  const [response] = await once(outgoing, 'response');
  return { status: response.statusCode, headers: response.headers, body: await text(response) };
}

it('lets no page frame it', async () => {
  for (const path of ['/', '/elsewhere']) {
    expect((await ask('GET', path)).headers['x-frame-options']).toBe('DENY');
  }
});

async function upgrade(
  host: string,
  protocol: string,
  path = '/',
  to = port,
  origin: string | undefined = `http://127.0.0.1:${to}`,
): Promise<string> {
  const socket = connect(to, '127.0.0.1');
  onTestFinished(() => void socket.destroy());
  socket.write(
    [
      `GET ${path} HTTP/1.1`,
      `Host: ${host}`,
      'Connection: Upgrade',
      'Upgrade: websocket',
      'Sec-WebSocket-Version: 13',
      'Sec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==',
      `Sec-WebSocket-Protocol: ${protocol}`,
      ...(origin ? [`Origin: ${origin}`] : []),
      '',
      '',
    ].join('\r\n'),
  );
  // An accepted socket stays open, so only its first piece is read.
  const first = await Promise.race([
    once(socket, 'data').then(([data]) => String(data)),
    once(socket, 'close').then(() => ''),
  ]);
  socket.destroy();
  return first;
}

describe('development server', { timeout: 60_000 }, () => {
  it('listens on loopback and serves the page', async () => {
    expect(server?.httpServer?.address()).toMatchObject({ address: '127.0.0.1' });
    expect((await ask('GET', '/')).body).toContain('<div id="root">');
  });

  it('forwards without the origin, and nothing that was refused', async () => {
    const own = { Origin: `http://127.0.0.1:${port}`, 'Sec-Fetch-Site': 'same-origin' };
    const json = { ...own, 'Content-Type': 'application/json' };
    expect((await ask('POST', '/query', json)).body).toBe('upstream');
    expect((await ask('POST', '/query/cancel', json)).body).toBe('upstream');
    expect((await ask('OPTIONS', '/query/cancel', own)).status).toBe(405);
    expect((await ask('POST', '/query', { ...json, 'Content-Type': 'text/plain' })).status).toBe(
      415,
    );
    expect((await ask('GET', '/', { Host: `evil.example:${port}` })).status).toBe(403);
    const preflight = await ask('OPTIONS', '/query', {
      Origin: 'http://localhost:3000',
      'Access-Control-Request-Method': 'POST',
    });
    expect(preflight.status).toBe(403);
    // Vite's own cross-origin answers are off.
    const allowed = await ask('OPTIONS', '/query', own);
    expect([allowed.status, allowed.headers['access-control-allow-methods']]).toEqual([
      405,
      undefined,
    ]);
    expect(seen).toEqual([
      ['POST', '/query', undefined],
      ['POST', '/query/cancel', undefined],
    ]);
  });

  it('forwards the admin routes, and nothing of them that was refused', async () => {
    const before = seen.length;
    const own = { Origin: `http://127.0.0.1:${port}`, 'Sec-Fetch-Site': 'same-origin' };
    const json = { ...own, 'Content-Type': 'application/json' };
    for (const path of ['/indexes', '/index-jobs/12', '/metrics']) {
      expect((await ask('GET', path, own)).body).toBe('upstream');
    }
    expect((await ask('POST', '/indexes', json)).body).toBe('upstream');
    expect((await ask('DELETE', '/indexes', { ...json, 'Content-Length': '0' })).body).toBe(
      'upstream',
    );
    expect((await ask('DELETE', '/indexes', json)).status).toBe(411);
    const foreign = { ...json, Origin: 'http://evil.example', 'Content-Length': '0' };
    expect((await ask('DELETE', '/indexes', foreign)).status).toBe(403);
    // Not a target of the database server: whatever serves it here, nothing is passed on.
    await ask('GET', '/index-jobs/1/../../metrics?x', own);
    expect(seen.slice(before).map(([method, path]) => `${method} ${path}`)).toEqual([
      'GET /indexes',
      'GET /index-jobs/12',
      'GET /metrics',
      'POST /indexes',
      'DELETE /indexes',
    ]);
  });

  // Without a `file`, the route answers 500 and opens nothing.
  it('keeps another site from the editor route', async () => {
    const editor = '/__open-in-editor';
    const ways: Record<string, string>[] = [
      // An image or frame of another port, a link or window of another site.
      { 'Sec-Fetch-Site': 'same-site', 'Sec-Fetch-Mode': 'no-cors', 'Sec-Fetch-Dest': 'image' },
      { 'Sec-Fetch-Site': 'same-site', 'Sec-Fetch-Mode': 'navigate', 'Sec-Fetch-Dest': 'iframe' },
      {
        'Sec-Fetch-Site': 'cross-site',
        'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Dest': 'document',
      },
      { 'Sec-Fetch-Site': 'cross-site', Origin: 'null' },
    ];
    for (const headers of ways) expect((await ask('GET', editor, headers)).status).toBe(403);
    const form = { 'Sec-Fetch-Site': 'cross-site', Origin: 'http://evil.example' };
    expect((await ask('POST', editor, form)).status).toBe(403);
    // A browser without Fetch Metadata, loading an image: neither header.
    expect((await ask('GET', editor)).status).toBe(403);
    expect((await ask('GET', editor, { 'Sec-Fetch-Site': 'same-origin' })).status).toBe(500);
  });

  it('leaves only its own reload socket to be upgraded', async () => {
    expect(await upgrade(`127.0.0.1:${port}`, 'vite-ping')).toMatch(/^HTTP\/1\.1 101 /);
    expect(await upgrade(`evil.example:${port}`, 'vite-ping')).toBe('');
    expect(await upgrade(`127.0.0.1:${port}`, 'chat')).toBe('');
    // No browser leaves the origin out; a default argument would put it back, so an empty one.
    expect(await upgrade(`127.0.0.1:${port}`, 'vite-ping', '/', port, '')).toBe('');
    for (const path of ['/not-reload', '//', '/a/..']) {
      expect(await upgrade(`127.0.0.1:${port}`, 'vite-ping', path)).toBe('');
    }
  });

  it('takes the reload path from the resolved configuration', async () => {
    const moved = await createServer({ ...settings(), server: { port: 0, ws: { path: 'hot' } } });
    onTestFinished(() => moved.close());
    await moved.listen();
    const at = (moved.httpServer?.address() as AddressInfo | undefined)?.port ?? 0;
    const ping = (path: string) => upgrade(`127.0.0.1:${at}`, 'vite-ping', path, at);
    expect(await ping('/hot')).toMatch(/^HTTP\/1\.1 101 /);
    expect(await ping('/')).toBe('');
  });

  it('refuses to listen anywhere else', async () => {
    for (const host of ['0.0.0.0', 'localhost', '::1']) {
      await expect(createServer(settings(host))).rejects.toThrow('on 127.0.0.1 only');
    }
  });

  it.each(['vite.config.ts', 'vite.harness.config.ts'])(
    'is configured so by %s, and is no part of a build',
    async (name) => {
      const configFile = join(WORKSPACE, name);
      const serve = await resolveConfig({ configFile, logLevel: 'silent' }, 'serve');
      expect(serve.server).toMatchObject({
        host: '127.0.0.1',
        port: 5173,
        strictPort: true,
        cors: false,
      });
      const built = await resolveConfig({ configFile, logLevel: 'silent' }, 'build');
      const names = ({ plugins }: typeof serve) => plugins.map(({ name }) => name);
      expect(names(serve)).toContain('grax-dev-proxy');
      expect(names(built)).not.toContain('grax-dev-proxy');
    },
  );
});
