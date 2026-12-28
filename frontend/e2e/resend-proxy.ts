/**
 * Stands between a browser and the server of the page as a network that fails: it resets the
 * connection that a statement or a change to the indexes came on, before or after the server behind
 * it has had it.
 * It says what came on which connection, so that what the browser sends again by itself is seen.
 */
import { once } from 'node:events';
import {
  createServer,
  type IncomingHttpHeaders,
  type OutgoingHttpHeaders,
  request as send,
} from 'node:http';
import type { AddressInfo, Socket } from 'node:net';

/**
 * What is done with a statement or a change: passed on and answered; reset before anything of it is passed on;
 * or passed on and its answer kept back until the test says to reset.
 */
export type Act = 'pass' | 'drop' | 'hold';

interface Came {
  /** Which connection it came on, and which request of that connection it was; both from 1. */
  connection: number;
  ordinal: number;
  /** The whole answer of the server behind, once it is read; none of one that was dropped. */
  answer?: { status: number; body: string };
}

export interface Statement extends Came {
  handle: string;
}

/** A create or a drop of an index. */
export interface Change extends Came {
  method: string;
  body: string;
}

export interface Held {
  statement: Came;
  /** The server behind has given all of its answer, none of which the browser has. */
  answered: Promise<unknown>;
  /** The connection to the browser is closed, by either side. */
  left: Promise<unknown>;
  reset(): void;
}

/** Said of one connection, so not passed on. */
const HOP = ['connection', 'keep-alive', 'transfer-encoding', 'content-length'];
const passed = (headers: IncomingHttpHeaders) =>
  Object.fromEntries(Object.entries(headers).filter(([name]) => !HOP.includes(name)));

/**
 * Only the connections that carried a statement or a change are left open for another request, which leaves the
 * browser no used connection to send one again on. An open connection is never closed for being idle,
 * however slow the machine.
 */
export async function resendProxy(origin: string) {
  const upstream = new URL(origin);
  const statements: Statement[] = [];
  const changes: Change[] = [];
  const connections = new Map<Socket, { id: number; requests: number }>();
  const plan: Act[] = [];
  const held: Held[] = [];
  const waiting: (() => void)[] = [];
  const outgoing = new Set<ReturnType<typeof send>>();
  let own = '';

  const server = createServer((incoming, answer) => {
    const on = connections.get(incoming.socket);
    if (!on) return;
    const ordinal = ++on.requests;
    const parts: Buffer[] = [];
    incoming.on('error', () => {});
    incoming.on('data', (part: Buffer) => parts.push(part));
    incoming.on('end', () => {
      const body = Buffer.concat(parts);
      const { url = '', method = 'GET' } = incoming;
      const asks = url === '/query';
      let statement: Came | undefined;
      if (asks) {
        const { query_handle: handle } = JSON.parse(body.toString());
        const made = { connection: on.id, ordinal, handle: String(handle) };
        statements.push(made);
        statement = made;
      } else if (url === '/indexes' && method !== 'GET') {
        const made = { connection: on.id, ordinal, method, body: body.toString() };
        changes.push(made);
        statement = made;
      }
      // What the plan is of, and what keeps its connection.
      const kept = statement !== undefined;
      const act = (kept && plan.shift()) || 'pass';
      if (act === 'drop') return void incoming.socket.resetAndDestroy();

      // The server behind knows itself by its own name, and refuses another.
      const headers: OutgoingHttpHeaders = { ...passed(incoming.headers), host: upstream.host };
      if (headers.origin === own) headers.origin = upstream.origin;
      // Node would send the body of a `DELETE` with no frame.
      if (method === 'POST' || method === 'DELETE') headers['content-length'] = `${body.length}`;
      const onward = send(`${upstream.origin}${url}`, { method, headers, agent: false });
      outgoing.add(onward);
      onward.on('close', () => outgoing.delete(onward));
      onward.on('error', () => incoming.socket.destroy());

      const answered = once(onward, 'response').then(async ([from]) => {
        const got: Buffer[] = [];
        for await (const part of from) got.push(part as Buffer);
        const whole = Buffer.concat(got);
        if (statement) statement.answer = { status: from.statusCode, body: whole.toString() };
        return { status: from.statusCode as number, headers: from.headers, whole };
      });
      answered.catch(() => incoming.socket.destroy());
      onward.end(body);

      if (act === 'hold' && statement) {
        const socket = incoming.socket;
        held.push({
          statement,
          answered,
          // Not `once`, which rejects for a reset from the other side.
          left: socket.destroyed
            ? Promise.resolve()
            : new Promise((done) => socket.once('close', done)),
          reset: () => void socket.resetAndDestroy(),
        });
        for (const wake of waiting.splice(0)) wake();
        return;
      }
      void answered
        .then(({ status, headers: from, whole }) => {
          if (answer.destroyed) return;
          answer.writeHead(status, {
            ...passed(from),
            ...(method !== 'HEAD' && status !== 204 && { 'content-length': whole.length }),
            ...(!kept && { connection: 'close' }),
          });
          answer.end(whole);
        })
        .catch(() => incoming.socket.destroy());
    });
  });
  server.keepAliveTimeout = 0;
  let seen = 0;
  server.on('connection', (socket: Socket) => {
    connections.set(socket, { id: ++seen, requests: 0 });
    socket.on('close', () => connections.delete(socket));
  });
  await once(server.listen(0, '127.0.0.1'), 'listening');
  own = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  return {
    origin: own,
    /** Every statement that came, in order. */
    statements,
    /** Every create and drop that came, in order. */
    changes,
    /** What is done with the next statements and changes; the ones after them pass. */
    plan: (...acts: Act[]) => void plan.push(...acts),
    /** The held statement of this place among the held, from 0, once it has come. */
    async held(at: number): Promise<Held> {
      for (;;) {
        const found = held[at];
        if (found) return found;
        await new Promise<void>((wake) => waiting.push(wake));
      }
    },
    close() {
      for (const each of outgoing) each.destroy();
      return new Promise<void>((done) => {
        server.close(() => done());
        server.closeAllConnections();
      });
    },
  };
}
