import { gzipSync } from 'node:zlib';
import type { Served } from '../e2e/static-server.ts';

export const SIZE_LIMIT = 1_048_576;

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

/** A first load may only get files of the build, from the test server that sent the page. */
export function loadProblems(
  server: { origin: string; files: Map<string, Buffer>; log: Served[]; violations: string[] },
  { requests, errors }: PageLoad,
): string[] {
  const problems = [...errors, ...server.violations];
  const asked = new Set<string>();
  for (const { method, url } of requests) {
    const { origin, pathname, search, username } = new URL(url);
    const own = origin === server.origin && search === '' && username === '';
    if (method === 'GET' && own && server.files.has(pathname)) asked.add(pathname);
    else problems.push(`request not allowed: ${method} ${url}`);
  }
  for (const { method, path, status, cut } of server.log) {
    // The browser says nothing of some answers it did not get whole.
    if (cut) problems.push(`failed load: ${path} was cut`);
    else if (status !== 200) problems.push(`failed load: ${status} ${path}`);
    else if (method !== 'GET' || !asked.has(path)) {
      problems.push(`the browser did not report: ${method} ${path}`);
    }
  }
  const served = new Set(server.log.map(({ path }) => path));
  for (const path of asked) if (!served.has(path)) problems.push(`never served: ${path}`);
  if (!asked.has('/')) problems.push('the page was not loaded');
  return problems;
}

/** The compressed size of each distinct file among the requested paths. */
export function loadedSize(files: Map<string, Buffer>, paths: string[]) {
  // `/` and `/index.html` are one file, held once.
  const bodies = new Set(paths.map((path) => files.get(path)));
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
