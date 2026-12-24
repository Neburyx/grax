/**
 * For the end states that need the database server to be in a certain state: reads that hold every
 * one of its places, and a forwarder that changes a request, keeps the server's answer and can break
 * it off.
 */
import { randomBytes } from 'node:crypto';
import { type ClientRequest, type IncomingMessage, type RequestListener, request } from 'node:http';
import { decodeParams, encodeQueryHandle, encodeRequest } from '@grax/wire';
import type { Own } from './closing.ts';

/** As many reads as the server runs at once. */
export const OCCUPANTS = 8;

/** About 128 MiB of rows: far more than the server's channel and the sockets' buffers take. */
const PARAMS = `{"rows":[${Array(65_536).fill(0)}],"v":"${'x'.repeat(2_048)}"}`;

/**
 * Starts the reads, straight to the server, and never reads what they answer, so that none can
 * finish. `statuses` is there once each has an answer, which the server begins only with a first row
 * in hand. All are started before this returns. They are the test's to close before the first is
 * made, and one that cannot be made gives up those before it.
 */
export function occupy(own: Own, database: string, signal: AbortSignal) {
  const reads: ClientRequest[] = [];
  const responses: IncomingMessage[] = [];
  const release = () => {
    for (const read of reads) read.destroy();
  };
  own.later(async () => release());
  const make = (at: number) => {
    const body = encodeRequest({
      queryHandle: encodeQueryHandle(randomBytes(16)),
      statement: 'UNWIND $rows AS r RETURN $v AS v',
      mode: 'read',
      params,
      // The longest there is.
      requestedDeadline: { timeoutMs: 300_000n },
    });
    const read = request(`${database}/query`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      agent: false,
    });
    reads.push(read);
    const status = new Promise<number>((done, failed) => {
      read.on('error', failed);
      read.on('response', (response) => {
        response.pause();
        responses[at] = response;
        // Given up later, with the rows still coming.
        response.on('error', () => {});
        done(response.statusCode ?? 0);
      });
      signal.addEventListener('abort', () => failed(signal.reason));
    });
    // Taken up at once: nothing may be left to reject if a later one cannot be made.
    status.catch(() => {});
    read.end(body);
    return status;
  };
  const params = decodeParams(PARAMS);
  let statuses: Promise<number>[];
  try {
    statuses = Array.from({ length: OCCUPANTS }, (_, at) => make(at));
  } catch (error) {
    release();
    throw error;
  }
  return {
    statuses: Promise.all(statuses),
    /** Of each: whether its answer is there, paused, and not one byte of it has been read. */
    unread: () =>
      reads.map((_, at) => {
        const response = responses[at];
        if (!response) return false;
        return response.isPaused() && !response.readableDidRead && !response.destroyed;
      }),
    release,
  };
}

export interface Forwarding {
  /** A text of a request's body, and what goes to the server in its place. */
  replace?: [string, string];
  /** The answer to the first statement gets so many of its bytes, and then the connection ends. */
  breakAt?: number;
}

/**
 * Stands between the page's server and the database server. A request and its answer pass whole, but
 * for what is asked for above; a statement's answer is read whole before any of it goes on, and kept
 * by the handle of the statement. An answer that the server does not finish is broken off.
 */
export function forwarder(database: string, { replace, breakAt }: Forwarding = {}) {
  const answers = new Map<string, { status: number; body: string }>();
  const sent = new Set<ClientRequest>();
  let replaced = 0;
  let breaking = breakAt !== undefined;
  const listener: RequestListener = (incoming, answer) => {
    const drop = () => void answer.destroy();
    const statement = incoming.url === '/query';
    const breaks = statement && breaking;
    if (breaks) breaking = false;
    const asked: Buffer[] = [];
    incoming.on('error', drop);
    incoming.on('data', (part: Buffer) => asked.push(part));
    incoming.on('end', () => {
      if (answer.destroyed) return;
      let body = Buffer.concat(asked).toString();
      if (replace) {
        const parts = body.split(replace[0]);
        replaced += parts.length - 1;
        body = parts.join(replace[1]);
      }
      const { 'transfer-encoding': _, ...given } = incoming.headers;
      const headers = { ...given, host: new URL(database).host };
      if (incoming.method === 'POST') headers['content-length'] = `${Buffer.byteLength(body)}`;
      const options = { method: incoming.method, headers, agent: false };
      const outgoing = request(`${database}${incoming.url}`, options, (from) => {
        const got: Buffer[] = [];
        from.on('error', drop);
        from.on('data', (part: Buffer) => got.push(part));
        from.on('end', () => {
          if (!from.complete) return drop();
          const whole = Buffer.concat(got);
          const status = from.statusCode ?? 502;
          if (statement) {
            try {
              const { query_handle: handle } = JSON.parse(body);
              answers.set(handle, { status, body: whole.toString() });
            } catch {
              // No statement: no handle to keep its answer by.
            }
          }
          const { 'content-length': _, 'transfer-encoding': __, ...unsized } = from.headers;
          if (!breaks) {
            answer.writeHead(status, { ...unsized, 'content-length': whole.length }).end(whole);
            return;
          }
          // With no length announced and no end written, what goes out cannot pass for whole.
          answer.writeHead(status, unsized);
          answer.write(whole.subarray(0, breakAt), drop);
        });
      });
      sent.add(outgoing);
      outgoing.on('close', () => sent.delete(outgoing));
      outgoing.on('error', drop);
      answer.on('close', () => outgoing.destroy());
      outgoing.end(body);
    });
  };
  return {
    listener,
    /** The server's answer to the statement of this handle, once it has given all of it. */
    answer: (handle: string) => answers.get(handle),
    /** How often the text has been replaced. */
    replaced: () => replaced,
    close() {
      for (const outgoing of sent) outgoing.destroy();
    },
  };
}
