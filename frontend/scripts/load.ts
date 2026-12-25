import { gzipSync } from 'node:zlib';
import type { Served } from '../e2e/static-server.ts';

export const SIZE_LIMIT = 1_048_576;
/** What a page asks for at its load that is not a file of its build: the schema, once. */
export const SCHEMA_PATH = '/schema';

export interface PageLoad {
  /** Every request and redirect hop of the browser context. */
  requests: { method: string; url: string }[];
  errors: string[];
}

/**
 * Waits for the requests to end: none open, and none started or ended for `quiet` ms. The answer is
 * what to report if that has not happened within `bound` ms of waiting.
 */
export function settling(quiet: number, bound: number) {
  const open = new Set<unknown>();
  let changed = () => {};
  return {
    started(request: unknown) {
      open.add(request);
      changed();
    },
    ended(request: unknown) {
      open.delete(request);
      changed();
    },
    settled: () =>
      new Promise<string[]>((done) => {
        let timer: ReturnType<typeof setTimeout> | undefined;
        const finish = (problems: string[]) => {
          clearTimeout(timer);
          clearTimeout(limit);
          changed = () => {};
          done(problems);
        };
        const limit = setTimeout(
          () => finish([`the requests did not settle: ${open.size} open after ${bound} ms`]),
          bound,
        );
        changed = () => {
          clearTimeout(timer);
          if (open.size === 0) timer = setTimeout(finish, quiet, []);
        };
        changed();
      }),
  };
}

/**
 * A first load may only get files of the build, from the test server that sent the page, and the
 * schema, once for each time the page is loaded, answered by that server's own stub.
 */
export function loadProblems(
  server: { origin: string; files: Map<string, Buffer>; log: Served[]; violations: string[] },
  { requests, errors }: PageLoad,
): string[] {
  const problems = [...errors, ...server.violations];
  const asked = new Set<string>();
  let pages = 0;
  let reads = 0;
  for (const { method, url } of requests) {
    // By its whole address: with a query, another method or another spelling it is not this.
    if (method === 'GET' && url === `${server.origin}${SCHEMA_PATH}`) {
      reads += 1;
      // At any point: a later load does not make up for a second read in an earlier one.
      if (reads > pages) {
        problems.push(`the schema was asked for ${reads} times in ${pages} loads of the page`);
      }
      continue;
    }
    const { origin, pathname, search, username } = new URL(url);
    const own = origin === server.origin && search === '' && username === '';
    if (method === 'GET' && own && server.files.has(pathname)) {
      asked.add(pathname);
      if (server.files.get(pathname) === server.files.get('/')) pages += 1;
    } else problems.push(`request not allowed: ${method} ${url}`);
  }
  let stubbed = 0;
  for (const { method, path, status, cut, stub } of server.log) {
    // The browser says nothing of some answers it did not get whole.
    if (cut) problems.push(`failed load: ${path} was cut`);
    else if (status !== 200) problems.push(`failed load: ${status} ${path}`);
    else if (stub && method === 'GET' && path === SCHEMA_PATH) stubbed += 1;
    else if (method !== 'GET' || !asked.has(path)) {
      problems.push(`the browser did not report: ${method} ${path}`);
    }
  }
  if (reads < pages) {
    problems.push(`the schema was asked for ${reads} times in ${pages} loads of the page`);
  }
  if (stubbed !== reads) {
    problems.push(`the stub answered ${stubbed} of ${reads} reads of the schema`);
  }
  const served = new Set(server.log.map(({ path }) => path));
  for (const path of asked) if (!served.has(path)) problems.push(`never served: ${path}`);
  if (!asked.has('/')) problems.push('the page was not loaded');
  return problems;
}

/** The compressed size of each distinct file among the requested paths. */
export function loadedSize(files: Map<string, Buffer>, paths: string[]) {
  // `/` and `/index.html` are one file, held once.
  // The schema is no file of the build, and is not counted.
  const bodies = new Set(
    paths.filter((path) => path !== SCHEMA_PATH).map((path) => files.get(path)),
  );
  let bytes = 0;
  for (const body of bodies) {
    if (!body) throw new Error('a requested path has no file to measure');
    bytes += gzipSync(body).length;
  }
  return { files: bodies.size, bytes };
}

export function sizeProblems(bytes: number): string[] {
  return bytes <= SIZE_LIMIT ? [] : [`first load is ${bytes} bytes gzipped, over ${SIZE_LIMIT}`];
}
