/**
 * What a development or test server lets through to the database server. The database server refuses
 * a request that has an `Origin` or that is addressed to a name other than `localhost`, so this
 * server forwards neither; it asks of each request that it is its own page's, which the database
 * server then cannot tell. It protects against web pages, not against local programs.
 */
import { type IncomingMessage, type ServerResponse, request as send } from 'node:http';
import { pipeline } from 'node:stream';

/** The only request targets that are forwarded, compared byte for byte, with their methods. */
const API = new Map([
  ['/health', ['GET']],
  ['/schema', ['GET']],
  ['/query', ['POST']],
  ['/query/cancel', ['POST']],
  ['/indexes', ['GET', 'POST', 'DELETE']],
  ['/metrics', ['GET']],
]);
/**
 * The one target that holds a number: digits and nothing else, so no encoding, no `..`, no query and
 * no further segment. Without the flag `m`, `$` is the very end of the target.
 */
const JOB = /^\/index-jobs\/[0-9]{1,20}$/;
/** The methods of a target that is forwarded; `undefined` for any other target. */
const methodsOf = (target: string) => (JOB.test(target) ? ['GET'] : API.get(target));
/** The methods that carry a body: held to the rules of origin and content type. */
const BODIED = ['POST', 'DELETE'];
const TO_UPSTREAM = ['content-type', 'accept', 'content-length'];
const TO_BROWSER = [
  'content-type',
  'content-length',
  'cache-control',
  'x-request-id',
  'x-content-type-options',
  'cross-origin-resource-policy',
];
/** What the database server says of every answer, which the guard's own answers say too. */
const REFUSED = {
  'x-content-type-options': 'nosniff',
  'cross-origin-resource-policy': 'same-origin',
};
const RELOAD = ['vite-hmr', 'vite-ping'];
/** The values of `Sec-Fetch-Site`: the first two say that no other site sent the request. */
const OWN_SITES = ['same-origin', 'none'];
const SITES = [...OWN_SITES, 'same-site', 'cross-site'];

export type Verdict = 'forward' | 'local' | number;

/** `rawHeaders` rather than `headers`, which drops or joins a header that is sent twice. */
export function judge(method: string, target: string, rawHeaders: string[], port: number): Verdict {
  const values = (name: string) =>
    rawHeaders.filter((_, at) => at % 2 === 1 && rawHeaders[at - 1]?.toLowerCase() === name);
  const verb = method.toUpperCase();
  const own = `127.0.0.1:${port}`;
  const [host, ...hosts] = values('host');
  const origins = values('origin');
  const lengths = values('content-length');

  if (!target.startsWith('/')) return 404;
  if (host !== own || hosts.length > 0) return 403;
  if (origins.length > 1 || origins.some((origin) => origin !== `http://${own}`)) return 403;
  if (lengths.length > 1 || (lengths.length > 0 && values('transfer-encoding').length > 0)) {
    return 400;
  }
  const sites = values('sec-fetch-site');
  const allowed = methodsOf(target);
  if (allowed === undefined) {
    if (verb !== 'GET' && verb !== 'HEAD') return 405;
    // A development server acts on some addresses and serves sources. A browser sends no
    // `Origin` with an image or a link, and an old one no `Sec-Fetch-Site` either: all but the
    // page itself needs a request that says it is no other site's.
    if (sites.length > 1) return 403;
    const [site] = sites;
    if (target === '/') return site === undefined || SITES.includes(site) ? 'local' : 403;
    return site !== undefined && OWN_SITES.includes(site) ? 'local' : 403;
  }
  if (sites.length !== 1 || sites[0] !== 'same-origin') return 403;
  if (!allowed.includes(verb)) return 405;
  if (BODIED.includes(verb)) {
    // A browser names the origin of every POST and DELETE.
    if (origins.length === 0) return 403;
    const types = values('content-type');
    if (types.length !== 1 || types[0] !== 'application/json') return 415;
    // Node sends the body of a `DELETE` on without a frame unless its length is given: the server
    // would read it as a request of its own.
    if (verb === 'DELETE' && lengths.length === 0) return 411;
  }
  return 'forward';
}

/**
 * Answers without a body. Node reads off what is still to come of the request and keeps the
 * connection until it is idle: closing on unread bytes would reset it and lose the answer.
 */
function refuse(response: ServerResponse, status: number, added: Added): void {
  response.writeHead(status, { ...added, ...REFUSED, 'Content-Length': 0 }).end();
}

/** Headers for every answer of the guard; named in lower case, each replaces the upstream's. */
type Added = Record<string, string>;

const pick = (from: IncomingMessage, names: string[]) =>
  Object.fromEntries(
    names.flatMap((name) => {
      const value = from.headers[name];
      return value === undefined ? [] : [[name, value]];
    }),
  );

/** Streams both ways. The request carries no `Origin`, nor anything else that is not listed. */
function forward(
  request: IncomingMessage,
  response: ServerResponse,
  upstream: URL,
  added: Added,
): void {
  const bodied = BODIED.includes(request.method?.toUpperCase() ?? '');
  const outgoing = send({
    host: upstream.hostname,
    port: upstream.port,
    method: request.method?.toUpperCase(),
    path: request.url,
    // What describes a body goes only with a body.
    headers: { ...pick(request, bodied ? TO_UPSTREAM : ['accept']), host: upstream.host },
    agent: false,
  });
  let answered = false;
  // Also when the browser leaves: the upstream request goes with it.
  response.on('close', () => outgoing.destroy());
  outgoing.on('response', (answer) => {
    answered = true;
    response.writeHead(answer.statusCode ?? 502, { ...pick(answer, TO_BROWSER), ...added });
    response.flushHeaders();
    // A cut answer breaks the response off: it is never ended as if it were whole.
    // What is left of the request after the answer is read and dropped, never cut off.
    pipeline(answer, response, () => request.unpipe(outgoing).resume());
  });
  outgoing.on('error', () => {
    // Read on, as after an answer: a paused upload would be reset when the connection ends.
    request.unpipe(outgoing).resume();
    // After an answer has begun, its own stream says how it ends.
    if (answered || response.destroyed) return;
    refuse(response, 502, added);
  });
  // A GET has no body to pass on; unframed bytes would be read as another request.
  if (bodied) {
    // Node holds the headers back until the first piece of a body, which may be long in coming.
    outgoing.flushHeaders();
    request.pipe(outgoing);
  } else outgoing.end();
}

/** Judges one request; `local` serves what is not the database server's. */
export function guard(upstream: URL, added: Added = {}) {
  return (request: IncomingMessage, response: ServerResponse, local: () => void): void => {
    const { method = '', url = '', rawHeaders, socket } = request;
    const verdict = judge(method, url, rawHeaders, socket.localPort ?? 0);
    if (verdict === 'local') local();
    else if (verdict === 'forward') forward(request, response, upstream, added);
    else refuse(response, verdict, added);
  };
}

/**
 * No upgrade is forwarded; only the hot reload socket of the development server is left alone. A
 * browser names the origin of every WebSocket, and may say nothing of the site.
 */
export function allowsUpgrade(request: IncomingMessage, reloadPath: string): boolean {
  const { url = '', rawHeaders, headers, socket } = request;
  return (
    judge('GET', '/', rawHeaders, socket.localPort ?? 0) === 'local' &&
    headers.origin !== undefined &&
    url.split('?', 1)[0] === reloadPath &&
    RELOAD.includes(headers['sec-websocket-protocol'] ?? '')
  );
}
