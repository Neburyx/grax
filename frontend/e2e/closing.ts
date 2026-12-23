/** Listeners for one test: whatever it started is closed, however it ends. */
import { once } from 'node:events';
import { createServer, type RequestListener } from 'node:http';
import type { AddressInfo } from 'node:net';

export interface Own {
  /** A server on a free loopback port; its origin. Refused once the clean-up has begun. */
  listen(listener: RequestListener): Promise<string>;
  /** Something else to close: at once, if the clean-up has begun. */
  later(close: () => Promise<unknown>): void;
}

const OVER = 'the test is over: nothing more is listened on';

/**
 * `ended` is given the clean-up, for a runner to call when a test is over: one that is given up on
 * leaves `body` waiting, and nothing else would then close what it started.
 */
export async function closing<T>(
  body: (own: Own) => Promise<T>,
  ended?: (close: () => Promise<void>) => void,
): Promise<T> {
  const closers: (() => Promise<unknown>)[] = [];
  /** Every closer that has been started, and what went wrong in those that failed. */
  const started: Promise<unknown>[] = [];
  const errors: unknown[] = [];
  let begun = false;
  let reported = false;
  const start = (closer: () => Promise<unknown>) => {
    started.push((async () => closer())().catch((error: unknown) => errors.push(error)));
  };
  const later = (closer: () => Promise<unknown>) => {
    if (begun) start(closer);
    else closers.push(closer);
  };
  /** Each call waits for all that has been started, by it or before it. */
  const close = async () => {
    begun = true;
    for (const closer of closers.splice(0)) start(closer);
    // More may be started while these are waited for.
    for (let at = 0; at < started.length; at++) await started[at];
  };
  const own: Own = {
    async listen(listener) {
      if (begun) throw new Error(OVER);
      const server = createServer(listener);
      server.listen(0, '127.0.0.1');
      const listening = once(server, 'listening');
      later(async () => {
        // Closed before it listens, a server would go on to listen.
        await listening.catch(() => {});
        await new Promise((done) => {
          server.close(done);
          server.closeAllConnections();
        });
      });
      await listening;
      if (begun) throw new Error(OVER);
      return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    },
    later,
  };
  ended?.(async () => {
    await close();
    if (!reported && errors.length > 0) throw failures(errors);
  });
  let made: T;
  try {
    made = await body(own);
  } catch (error) {
    await close();
    reported = true;
    // The body's own error stays as it is, unless there is more to say; then it leads.
    throw errors.length === 0 ? error : failures([error, ...errors], { cause: error });
  }
  await close();
  reported = true;
  if (errors.length > 0) throw failures(errors);
  return made;
}

/** One error that says all of them. */
const failures = (errors: unknown[], options?: ErrorOptions) =>
  new AggregateError(errors, errors.map(String).join('\n'), options);
