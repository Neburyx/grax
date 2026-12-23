import { readdirSync, readFileSync } from 'node:fs';
import { createServer, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { extname, join, relative } from 'node:path';
import { INERT } from '../scripts/content.ts';
import { guard } from '../scripts/guard.ts';

const TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json',
  '.svg': 'image/svg+xml',
  '.txt': 'text/plain; charset=utf-8',
  ...Object.fromEntries(Object.entries(INERT).map(([kind, { type }]) => [kind, type])),
};

/** What the database server sends with every UI file. */
const PROTECTED = {
  'X-Content-Type-Options': 'nosniff',
  'Cross-Origin-Resource-Policy': 'same-origin',
};
const POLICY =
  "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; font-src 'self'; worker-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'";
const REPORTS = '/csp-report';
const PAGE_POLICY = {
  ...PROTECTED,
  'Content-Security-Policy': POLICY,
  // Only for this test server: the browser says nothing of some blocked calls, a worker's among
  // them, unless a policy asks for reports.
  'Content-Security-Policy-Report-Only': `${POLICY}; report-uri ${REPORTS}`,
  'Referrer-Policy': 'same-origin',
};

export interface Served {
  method: string;
  path: string;
  status: number;
}

/** The files of a folder by the request path that serves each. */
function builtFiles(folder: string): Map<string, Buffer> {
  const files = new Map<string, Buffer>();
  for (const entry of readdirSync(folder, { recursive: true, withFileTypes: true })) {
    if (!entry.isFile()) continue;
    const path = join(entry.parentPath, entry.name);
    if (!TYPES[extname(path)]) throw new Error(`no content type for ${entry.name}`);
    files.set(`/${relative(folder, path)}`, readFileSync(path));
  }
  const page = files.get('/index.html');
  if (!page) throw new Error('no index.html to serve');
  return files.set('/', page);
}

/**
 * Serves the build on a free loopback port and, given a database server, forwards to it what the
 * guard lets through. Every request is logged.
 */
export async function staticServer(folder: string, upstream?: string, port = 0) {
  const files = builtFiles(folder);
  const log: Served[] = [];
  const violations: string[] = [];
  const judged = upstream === undefined ? undefined : guard(new URL(upstream));
  const server = createServer((incoming, answer) => {
    const { method = '', url = '' } = incoming;
    if (method === 'POST' && url === REPORTS) {
      // Listed on arrival, so that a report still being read cannot be missed.
      const at = violations.push('policy violation') - 1;
      let report = '';
      incoming.on('data', (part) => {
        report += part;
      });
      incoming.on('end', () => {
        violations[at] = `policy violation: ${report}`;
        answer.writeHead(204, { ...PROTECTED, 'Cache-Control': 'no-store' }).end();
      });
      return;
    }
    const entry = { method, path: url, status: 0 };
    log.push(entry);
    // What the guard answers or forwards gets its status when the answer has gone.
    answer.on('finish', () => {
      entry.status = answer.statusCode;
    });
    if (judged) judged(incoming, answer, () => file(entry, answer));
    else file(entry, answer);
  });
  const file = (entry: Served, answer: ServerResponse) => {
    const { method, path: url } = entry;
    const readable = method === 'GET' || method === 'HEAD';
    const body = readable ? files.get(url) : undefined;
    entry.status = body ? 200 : 404;
    if (!body) {
      answer.writeHead(404, { ...PROTECTED, 'Cache-Control': 'no-store' }).end();
      return;
    }
    answer.writeHead(200, {
      ...PAGE_POLICY,
      'Content-Type': TYPES[url === '/' ? '.html' : extname(url)],
      'Content-Length': body.length,
      'Cache-Control': /^\/assets\/.*-[\w-]{8}\.\w+$/.test(url)
        ? 'max-age=31536000, immutable'
        : 'no-cache',
    });
    answer.end(method === 'HEAD' ? undefined : body);
  };
  await new Promise<void>((done, failed) => {
    server.once('error', failed).listen(port, '127.0.0.1', () => {
      server.off('error', failed);
      done();
    });
  });
  return {
    origin: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    files,
    log,
    violations,
    close: () =>
      new Promise<void>((done) => {
        server.close(() => done());
        server.closeAllConnections();
      }),
  };
}
