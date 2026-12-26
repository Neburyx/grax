import { readdirSync, readFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { extname, join, relative } from 'node:path';
import { INERT } from '../scripts/content.ts';
import { guard, judge } from '../scripts/guard.ts';
import { SCHEMA_PATH } from '../scripts/load.ts';

const TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json',
  '.svg': 'image/svg+xml',
  '.txt': 'text/plain; charset=utf-8',
  ...Object.fromEntries(Object.entries(INERT).map(([kind, { type }]) => [kind, type])),
};

/** What every answer that is not a file of the build says, a forwarded one too. */
const NOT_A_FILE = {
  // In lower case, so that what a database server sent under the same name is replaced.
  'cache-control': 'no-store',
  'x-content-type-options': 'nosniff',
  'cross-origin-resource-policy': 'same-origin',
};

/**
 * What a server with no database behind it answers a read of the schema with: one with no name.
 * Written out, as the gate reads this file before anything is installed.
 */
const NO_SCHEMA = Buffer.from(
  '{"format_version":3,"labels":[],"relationship_types":[],"property_keys":[]}',
);

/** Of a policy report no more than this many bytes are kept. */
const REPORT_LIMIT = 1 << 16;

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
  /** The connection ended before the answer did. */
  cut?: true;
  /** This server answered it itself, in place of a database server's schema. */
  stub?: true;
  /** What a request let through to `/query` or to cancel one asked for. Its statement is never kept. */
  sent?: Sent;
}

interface Sent {
  accept?: unknown;
  contentType?: unknown;
  handle?: unknown;
  mode?: unknown;
  framing?: unknown;
  version?: unknown;
  /** The requested deadline; not set where the request has no such member. */
  timeoutMs?: unknown;
}

/** The server's cap on a request body; more is not read for the log. */
const MAX_BODY = 4 * 1024 * 1024;

type Check = (value: unknown) => boolean;
const oneOf =
  (...values: unknown[]): Check =>
  (value) =>
    values.includes(value);
const media = oneOf('application/x-ndjson', 'application/json');
const handle: Check = (value) =>
  typeof value === 'string' && /^[A-Za-z0-9_-]{21}[AQgw]$/.test(value);
const u32: Check = (value) =>
  Number.isInteger(value) && (value as number) >= 0 && (value as number) <= 0xffffffff;
/** The log keeps only what it knows: anything else is `other`, never its text. */
const known = (value: unknown, is: Check) => (value === undefined || is(value) ? value : 'other');

/** Of a requested deadline only a number, `null` or the fixed word is kept. */
function timeoutOf(deadline: unknown) {
  if (deadline === null) return null;
  const members = Object(deadline) as { timeout_ms?: unknown };
  const alone = Object.keys(members).join() === 'timeout_ms';
  return alone && Number.isSafeInteger(members.timeout_ms) ? members.timeout_ms : 'other';
}

/** Reads beside the forwarder's own reading of the body, which starts in this same turn. */
function record(incoming: IncomingMessage, named: 'query_handle' | 'handle'): Sent {
  const sent: Sent = {
    accept: known(incoming.headers.accept, media),
    contentType: known(incoming.headers['content-type'], media),
  };
  const parts: Buffer[] = [];
  let size = 0;
  incoming.on('data', (part: Buffer) => {
    size += part.length;
    if (size <= MAX_BODY) parts.push(part);
  });
  incoming.on('end', () => {
    if (size > MAX_BODY) return;
    try {
      const body = JSON.parse(Buffer.concat(parts).toString());
      sent.handle = known(body[named], handle);
      sent.mode = known(body.mode, oneOf('auto', 'read', 'write'));
      sent.framing = known(body.framing, oneOf('json', 'ndjson'));
      sent.version = known(body.format_version, u32);
      if ('requested_deadline' in body) sent.timeoutMs = timeoutOf(body.requested_deadline);
    } catch {
      // What is no JSON leaves the headers alone.
    }
  });
  return sent;
}

/** Every file of a build, relative to it. What is neither a file nor a folder refuses it. */
export function filesUnder(folder: string): string[] {
  const entries = readdirSync(folder, { recursive: true, withFileTypes: true });
  return entries.flatMap((entry) => {
    if (entry.isDirectory()) return [];
    const path = relative(folder, join(entry.parentPath, entry.name));
    if (!entry.isFile()) throw new Error(`neither a file nor a folder: ${path}`);
    return [path];
  });
}

/** The files of a folder by the request path that serves each. */
function builtFiles(folder: string): Map<string, Buffer> {
  const files = new Map<string, Buffer>();
  for (const path of filesUnder(folder)) {
    if (!TYPES[extname(path)]) throw new Error(`no content type for ${path}`);
    files.set(`/${path}`, readFileSync(join(folder, path)));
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
  const judged = upstream === undefined ? undefined : guard(new URL(upstream), NOT_A_FILE);
  const server = createServer((incoming, answer) => {
    const { method = '', url = '' } = incoming;
    // Ahead of the guard: the framing proof has a page of another origin report here, so this one
    // route asks nothing of the host or the origin. It keeps a bounded text and forwards nothing.
    if (method === 'POST' && url === REPORTS) {
      // Listed on arrival, so that a report still being read cannot be missed.
      const at = violations.push('policy violation') - 1;
      // Kept as bytes and read once, so that a character that two pieces share stays whole.
      const report: Buffer[] = [];
      let room = REPORT_LIMIT;
      incoming.on('data', (part: Buffer) => {
        if (room === 0) return;
        const kept = part.subarray(0, room);
        room -= kept.length;
        report.push(kept);
      });
      incoming.on('end', () => {
        violations[at] = `policy violation: ${Buffer.concat(report)}`;
        answer.writeHead(204, NOT_A_FILE).end();
      });
      return;
    }
    const entry: Served = { method, path: url, status: 0 };
    log.push(entry);
    // What the guard answers or forwards gets its status when the answer has gone.
    answer.on('finish', () => {
      entry.status = answer.statusCode;
    });
    answer.on('close', () => {
      if (answer.writableFinished) return;
      entry.cut = true;
      if (answer.headersSent) entry.status = answer.statusCode;
    });
    const port = incoming.socket.localPort ?? 0;
    const named =
      url === '/query' ? 'query_handle' : url === '/query/cancel' ? 'handle' : undefined;
    if (judged && named && judge(method, url, incoming.rawHeaders, port) === 'forward') {
      entry.sent = record(incoming, named);
    }
    if (judged) judged(incoming, answer, () => file(entry, answer));
    else file(entry, answer);
  });
  const file = (entry: Served, answer: ServerResponse) => {
    const { method, path: url } = entry;
    if (!judged && method === 'GET' && url === SCHEMA_PATH) {
      entry.status = 200;
      entry.stub = true;
      answer.writeHead(200, {
        ...NOT_A_FILE,
        'Content-Type': 'application/json',
        'Content-Length': NO_SCHEMA.length,
      });
      answer.end(NO_SCHEMA);
      return;
    }
    const readable = method === 'GET' || method === 'HEAD';
    const body = readable ? files.get(url) : undefined;
    entry.status = body ? 200 : 404;
    if (!body) {
      answer.writeHead(404, NOT_A_FILE).end();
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
