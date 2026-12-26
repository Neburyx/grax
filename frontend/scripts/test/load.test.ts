import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { type IncomingMessage, request } from 'node:http';
import { join } from 'node:path';
import { gzipSync } from 'node:zlib';
import { decodeSchema } from '@grax/wire';
import { afterAll, afterEach, beforeAll, describe, expect, it, onTestFinished, vi } from 'vitest';
import { filesUnder, staticServer } from '../../e2e/static-server.ts';
import { loadedSize, loadProblems, settling, sizeProblems } from '../load.ts';
import { REPOSITORY } from '../repository.ts';

const origin = 'http://127.0.0.1:4000';
const page = Buffer.from('page');
const files = new Map([
  ['/', page],
  ['/index.html', page],
  ['/assets/a.js', Buffer.from('code')],
]);
const served = (path: string, status = 200) => ({ method: 'GET', path, status });
const asked = (url: string, method = 'GET') => ({ method, url });
const read = asked(`${origin}/schema`);
const answered = { ...served('/schema'), stub: true as const };
const good = {
  requests: [asked(`${origin}/`), asked(`${origin}/assets/a.js`), read],
  errors: [],
};
const log = [served('/'), served('/assets/a.js'), answered];

describe('request log', () => {
  it('accepts a load of built files', () => {
    expect(loadProblems({ origin, files, log, violations: [] }, good)).toEqual([]);
  });

  it.each([
    ['another port', asked('http://127.0.0.1:4001/assets/a.js')],
    ['another host name', asked('http://localhost:4000/assets/a.js')],
    ['another scheme', asked('https://127.0.0.1:4000/assets/a.js')],
    ['credentials', asked('http://u@127.0.0.1:4000/assets/a.js')],
    ['a query', asked(`${origin}/assets/a.js?x=1`)],
    ['a path outside the build', asked(`${origin}/query`)],
    ['another method', asked(`${origin}/assets/a.js`, 'POST')],
    ['a socket', asked('ws://127.0.0.1:4000/', 'WEBSOCKET')],
    ['a second read of the schema', read],
    ['a read of the schema with a query', asked(`${origin}/schema?x`)],
    ['a read of the schema with an empty query', asked(`${origin}/schema?`)],
    ['the schema by another method', asked(`${origin}/schema`, 'POST')],
    ['a path under the schema', asked(`${origin}/schema/`)],
    ['the schema of another origin', asked('http://127.0.0.1:4001/schema')],
  ])('refuses %s', (_, extra) => {
    const load = { ...good, requests: [...good.requests, extra] };
    expect(loadProblems({ origin, files, log, violations: [] }, load)).not.toEqual([]);
  });

  it.each([
    ['with a query', asked(`${origin}/schema?x`)],
    ['with an empty query', asked(`${origin}/schema?`)],
    ['by another method', asked(`${origin}/schema`, 'POST')],
  ])('does not take a read of the schema %s for the read', (_, other) => {
    const load = { ...good, requests: [...good.requests.slice(0, 2), other] };
    expect(loadProblems({ origin, files, log, violations: [] }, load)).toContain(
      `request not allowed: ${other.method} ${other.url}`,
    );
  });

  it('refuses an answer that was cut, whatever its status', () => {
    const cut = [served('/'), { ...served('/assets/a.js'), cut: true as const }, answered];
    expect(loadProblems({ origin, files, log: cut, violations: [] }, good)).toEqual([
      'failed load: /assets/a.js was cut',
    ]);
  });

  it.each([
    ['a missing file', [...log, served('/gone.js', 404)], good],
    ['a request only the server saw', [...log, served('/index.html')], good],
    ['a request the server never saw', [served('/'), answered], good],
    ['an error of the page', log, { ...good, errors: ['refused to connect'] }],
    ['no load at all', [], { requests: [], errors: [] }],
    ['no read of the schema', log.slice(0, 2), { ...good, requests: good.requests.slice(0, 2) }],
    ['a read that the server never saw', log.slice(0, 2), good],
    ['a read that the stub did not answer', [...log.slice(0, 2), served('/schema')], good],
    ['a second read that only the server saw', [...log, answered], good],
    ['a read that failed', [...log.slice(0, 2), { ...answered, status: 502 }], good],
    ['a read that was cut', [...log.slice(0, 2), { ...answered, cut: true as const }], good],
  ])('refuses %s', (_, seen, load) => {
    expect(loadProblems({ origin, files, log: seen, violations: [] }, load)).not.toEqual([]);
  });
});

it('takes one read of the schema for each load of the page', () => {
  const twice = { requests: [...good.requests, ...good.requests], errors: [] };
  const seen = [...log, ...log];
  expect(loadProblems({ origin, files, log: seen, violations: [] }, twice)).toEqual([]);
  const short = { requests: [...good.requests, ...good.requests.slice(0, 2)], errors: [] };
  const once = [...log, ...log.slice(0, 2)];
  expect(loadProblems({ origin, files, log: once, violations: [] }, short)).toEqual([
    'the schema was asked for 1 times in 2 loads of the page',
  ]);
});

it('refuses a second read in one load, though a later load asks none', () => {
  const [document, script] = good.requests;
  if (!document || !script) throw new Error('no requests');
  const requests = [document, script, read, read, document, script];
  const seen = [...log, answered, ...log.slice(0, 2)];
  expect(
    loadProblems({ origin, files, log: seen, violations: [] }, { requests, errors: [] }),
  ).toEqual(['the schema was asked for 2 times in 1 loads of the page']);
});

it('refuses a load with a policy report', () => {
  const server = { origin, files, log, violations: ['policy violation: eval'] };
  expect(loadProblems(server, good)).toEqual(['policy violation: eval']);
});

describe('settling', () => {
  afterEach(() => vi.useRealTimers());

  /** The answer of a wait of 500 ms quiet and 2,000 ms at most, at each step of fake time. */
  function waiting() {
    vi.useFakeTimers();
    const requests = settling(500, 2000);
    let answer: string[] | undefined;
    requests.started('a');
    void requests.settled().then((problems) => {
      answer = problems;
    });
    const later = async (ms: number) => {
      await vi.advanceTimersByTimeAsync(ms);
      return answer;
    };
    return { requests, later };
  }

  it('starts the quiet time again when a request ends or starts', async () => {
    const { requests, later } = waiting();
    expect(await later(300)).toBeUndefined();
    requests.ended('a');
    expect(await later(499)).toBeUndefined();
    requests.started('report');
    expect(await later(200)).toBeUndefined();
    requests.ended('report');
    expect(await later(499)).toBeUndefined();
    expect(await later(1)).toEqual([]);
  });

  it('gives up at the bound with a request still open', async () => {
    const { later } = waiting();
    expect(await later(1999)).toBeUndefined();
    expect(await later(1)).toEqual(['the requests did not settle: 1 open after 2000 ms']);
  });
});

describe('size', () => {
  it('adds each distinct file once', () => {
    const paths = ['/', '/index.html', '/assets/a.js', '/assets/a.js'];
    const bytes = gzipSync('page').length + gzipSync('code').length;
    expect(loadedSize(files, paths)).toEqual({ files: 2, bytes });
  });

  it('does not count the schema', () => {
    const bytes = gzipSync('page').length;
    expect(loadedSize(files, ['/', '/schema'])).toEqual({ files: 1, bytes });
  });

  it('cannot measure an unknown path', () => {
    expect(() => loadedSize(files, ['/gone.js'])).toThrow();
  });

  it('passes a first load of 1 MiB and refuses one byte more', () => {
    expect(sizeProblems(1_048_576)).toEqual([]);
    expect(sizeProblems(1_048_577)).toHaveLength(1);
  });
});

describe('static server', () => {
  let folder = '';
  let server: Awaited<ReturnType<typeof staticServer>>;
  const hashed = '/assets/index-Ab_9-xYz.js';

  beforeAll(async () => {
    const results = join(REPOSITORY, 'target/frontend/test-results');
    mkdirSync(results, { recursive: true });
    folder = mkdtempSync(join(results, 'served-'));
    mkdirSync(join(folder, 'assets'));
    writeFileSync(join(folder, 'index.html'), 'page');
    writeFileSync(join(folder, hashed), 'code');
    writeFileSync(join(folder, 'a.png'), 'x');
    writeFileSync(join(folder, 'a.woff2'), 'x');
    server = await staticServer(folder);
  });

  afterAll(async () => {
    await server?.close();
    if (folder) rmSync(folder, { recursive: true, force: true });
  });

  /** Sends the path as written; `fetch` would tidy it first. */
  const get = (path: string, method = 'GET') =>
    new Promise<{ status?: number; headers: Record<string, unknown> }>((done, failed) => {
      const { port } = new URL(server.origin);
      request({ host: '127.0.0.1', port, path, method }, (answer) => {
        answer
          .resume()
          .on('end', () => done({ status: answer.statusCode, headers: answer.headers }));
      })
        .on('error', failed)
        .end();
    });

  it('sends the page with the policy of the database server', async () => {
    expect((await get('/')).headers).toMatchObject({
      'content-security-policy':
        "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; font-src 'self'; worker-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
      'x-content-type-options': 'nosniff',
      'referrer-policy': 'same-origin',
      'cross-origin-resource-policy': 'same-origin',
      'content-type': 'text/html; charset=utf-8',
      'cache-control': 'no-cache',
    });
    expect((await get(hashed)).headers['cache-control']).toBe('max-age=31536000, immutable');
  });

  it.each(['/gone', '/assets', '//index.html', '/assets/../index.html', '/%69ndex.html', '/?a'])(
    'does not know %s',
    async (path) => {
      const answer = await get(path);
      expect(answer.status).toBe(404);
      expect(answer.headers['cache-control']).toBe('no-store');
    },
  );

  it('refuses a build with a link in it', async () => {
    const linked = mkdtempSync(join(folder, '..', 'linked-'));
    onTestFinished(() => rmSync(linked, { recursive: true }));
    writeFileSync(join(linked, 'index.html'), 'page');
    symlinkSync(join(linked, 'index.html'), join(linked, 'extra.js'));
    expect(() => filesUnder(linked)).toThrow('neither a file nor a folder: extra.js');
    await expect(staticServer(linked)).rejects.toThrow('neither a file nor a folder');
  });

  it('keeps no more than a little of a report', async () => {
    const before = server.violations.length;
    const signal = AbortSignal.timeout(10_000);
    const body = 'x'.repeat(100_000);
    await fetch(`${server.origin}/csp-report`, { method: 'POST', body, signal });
    const [kept = ''] = server.violations.splice(before);
    expect(kept).toBe(`policy violation: ${'x'.repeat(65_536)}`);
  });

  it('counts what it keeps of a report in bytes', async () => {
    const before = server.violations.length;
    // Three bytes each: the last one that fits is cut after its first.
    const signal = AbortSignal.timeout(10_000);
    const body = '€'.repeat(65_536);
    await fetch(`${server.origin}/csp-report`, { method: 'POST', body, signal });
    const [kept = ''] = server.violations.splice(before);
    expect(kept).toBe(`policy violation: ${'€'.repeat(21_845)}\ufffd`);
  });

  it('keeps whole a character of a report that two pieces share', async () => {
    const before = server.violations.length;
    const bytes = Buffer.from('€');
    const sending = request(`${server.origin}/csp-report`, { method: 'POST' });
    const answered = once(sending, 'response');
    sending.write(bytes.subarray(0, 1));
    // Another round to the server and back, so that the first piece is there alone.
    await get('/');
    sending.end(bytes.subarray(1));
    const [answer] = await answered;
    await once((answer as IncomingMessage).resume(), 'end');
    expect(server.violations.splice(before)).toEqual(['policy violation: €']);
  });

  it('asks for reports of the same policy and keeps them', async () => {
    const { headers } = await get('/');
    expect(headers['content-security-policy-report-only']).toBe(
      `${headers['content-security-policy']}; report-uri /csp-report`,
    );
    const signal = AbortSignal.timeout(10_000);
    const sent = await fetch(`${server.origin}/csp-report`, {
      method: 'POST',
      body: 'eval',
      signal,
    });
    expect(sent.status).toBe(204);
    expect(sent.headers.get('cache-control')).toBe('no-store');
    expect(server.violations).toEqual(['policy violation: eval']);
  });

  it('answers a read of the schema with one of no name, and says that it did', async () => {
    const signal = AbortSignal.timeout(10_000);
    const answer = await fetch(`${server.origin}/schema`, { signal });
    expect([answer.status, answer.headers.get('content-type')]).toEqual([200, 'application/json']);
    expect(answer.headers.get('cache-control')).toBe('no-store');
    // By the page's own decoder, so that another wire version shows here.
    expect(decodeSchema(await answer.text())).toEqual({
      labels: [],
      relationshipTypes: [],
      propertyKeys: [],
    });
    expect(server.log.at(-1)).toEqual({ method: 'GET', path: '/schema', status: 200, stub: true });
  });

  it.each([
    ['HEAD', '/schema'],
    ['POST', '/schema'],
    ['GET', '/schema?x'],
    ['GET', '/schema/'],
  ])('has no schema for %s %s', async (method, path) => {
    expect((await get(path, method)).status).toBe(404);
    expect(server.log.at(-1)).not.toHaveProperty('stub');
  });

  it('answers GET and HEAD only, and logs what it was asked', async () => {
    expect((await get('/', 'HEAD')).status).toBe(200);
    expect((await get('/', 'POST')).status).toBe(404);
    expect(server.log.at(-1)).toEqual({ method: 'POST', path: '/', status: 404 });
    expect(server.origin).toMatch(/^http:\/\/127\.0\.0\.1:\d+$/);
  });

  it('sends an image and a font with their types', async () => {
    expect((await get('/a.png')).headers['content-type']).toBe('image/png');
    expect((await get('/a.woff2')).headers['content-type']).toBe('font/woff2');
  });

  it('fails, rather than waiting, on a port it cannot have', async () => {
    const taken = Number(new URL(server.origin).port);
    await expect(staticServer(folder, undefined, taken)).rejects.toThrow('EADDRINUSE');
  });

  it('refuses a file it has no type for', async () => {
    writeFileSync(join(folder, 'a.bin'), 'x');
    // Closed again should it open after all.
    const opened = staticServer(folder).then((other) => other.close());
    await expect(opened).rejects.toThrow('no content type');
  });
});
