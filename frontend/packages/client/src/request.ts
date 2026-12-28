/** The one way the client asks the server for anything: what every request needs belongs here. */

/**
 * A path of the page's own origin: an address that begins with `//` would be another host's. The
 * content scan of the built files reads only addresses written out at a `fetch`, so for this one it
 * relies on this check.
 */
const OWN_PATH = /^\/[a-z]/;

/**
 * One `fetch`, on the page or in the worker. It hands back the answer as it is, so that the body can
 * be read as it arrives; bounds, deadlines and the meaning of the answer are the caller's. Nothing
 * the browser holds as a credential goes with it.
 */
export function request(
  path: `/${string}`,
  init: Pick<RequestInit, 'method' | 'body' | 'signal'> & { headers?: Record<string, string> },
): Promise<Response> {
  if (!OWN_PATH.test(path)) return Promise.reject(new TypeError('not a path of this origin'));
  return fetch(path, { ...init, cache: 'no-store', redirect: 'error', credentials: 'omit' });
}
