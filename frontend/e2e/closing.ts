/** Listeners for one test: whatever it started is closed, however it ends. */
import { once } from 'node:events';
import { createServer, type RequestListener } from 'node:http';
import type { AddressInfo } from 'node:net';

export interface Own {
  /** A server on a free loopback port; its origin. */
  listen(listener: RequestListener): Promise<string>;
  /** Something else to close. */
  later(close: () => Promise<unknown>): void;
}

export async function closing<T>(body: (own: Own) => Promise<T>): Promise<T> {
  const closers: (() => Promise<unknown>)[] = [];
  const own: Own = {
    async listen(listener) {
      const server = createServer(listener);
      // Before the start, so that no server can be left without one.
      closers.push(
        () =>
          new Promise((done) => {
            server.close(done);
            server.closeAllConnections();
          }),
      );
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
      return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    },
    later: (close) => void closers.push(close),
  };
  /** Every closer is started and waited for; the answer is what went wrong. */
  const close = async () => {
    const ends = await Promise.allSettled(closers.map(async (closer) => closer()));
    return ends.flatMap((end) => (end.status === 'rejected' ? [end.reason] : []));
  };
  let made: T;
  try {
    made = await body(own);
  } catch (error) {
    const more = await close();
    // The body's own error stays as it is, unless there is more to say; then it leads.
    throw more.length === 0 ? error : failures([error, ...more], { cause: error });
  }
  const failed = await close();
  if (failed.length > 0) throw failures(failed);
  return made;
}

/** One error that says all of them. */
const failures = (errors: unknown[], options?: ErrorOptions) =>
  new AggregateError(errors, errors.map(String).join('\n'), options);
