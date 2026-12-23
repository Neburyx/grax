/** A relay in front of the database server that holds chosen answers back partway. */
import { type ClientRequest, type RequestListener, request } from 'node:http';

export interface Holding {
  /** The first answers to statements that are held: so many of them. */
  count?: number;
  /** What a held answer gets before it stops: so many of its lines. */
  lines: number;
  /** Keeps the database server's connection open when the browser has left. */
  keep?: boolean;
}

interface Answer {
  stopped(): boolean;
  /** Passes on up to this many lines in all, and stops there. */
  release(lines?: number): void;
  /** Whether the database server's connection is still open. */
  open(): boolean;
}

/**
 * Stands between the page's server and the database server: each held answer to a statement gets its
 * first lines and nothing more until it is released or the connection ends. All else passes whole.
 * A connection that fails on either side breaks the answer off.
 */
export function holding(database: string, { count = 1, lines, keep = false }: Holding) {
  let toHold = count;
  /** By the handle of the statement. */
  const answers = new Map<string, Answer>();
  /** Every request to the database server that is not over, one still without an answer too. */
  const sent = new Set<ClientRequest>();
  const listener: RequestListener = (incoming, answer) => {
    const held = toHold > 0 && incoming.url === '/query';
    if (held) toHold -= 1;
    const asked: Buffer[] = [];
    const drop = () => void answer.destroy();
    /** Set once a held answer has begun. */
    let settle: (() => void) | undefined;
    const headers = { ...incoming.headers, host: new URL(database).host };
    const options = { method: incoming.method, headers, agent: false };
    const outgoing = request(`${database}${incoming.url}`, options, (from) => {
      from.on('error', drop);
      if (!answer.destroyed) answer.writeHead(from.statusCode ?? 502, from.headers);
      if (!held) return void from.pipe(answer);
      let handle: string;
      try {
        handle = JSON.parse(Buffer.concat(asked).toString()).query_handle;
      } catch {
        // No statement to hold by: this request ends, and nothing else.
        outgoing.destroy();
        return drop();
      }
      let limit = lines;
      let passed = 0;
      /** What came with the last line passed on; set while the answer is stopped. */
      let rest: Buffer | undefined;
      /** Whether the browser's side takes no more for now. */
      let full = false;
      let over = false;
      const write = (part: Buffer) => {
        if (!answer.destroyed && !answer.write(part)) full = true;
      };
      const pass = (part: Buffer) => {
        let end = 0;
        for (let at = part.indexOf(10); at >= 0 && passed < limit; at = part.indexOf(10, at + 1)) {
          passed += 1;
          end = at + 1;
        }
        if (passed < limit) return write(part);
        write(part.subarray(0, end));
        rest = part.subarray(end);
      };
      /** Alone says whether the database server is read, whatever has just happened. */
      settle = () => {
        const stopped = rest !== undefined;
        if (answer.destroyed || stopped || full) from.pause();
        else from.resume();
        // The end is passed on only once nothing is held back.
        if (over && !stopped && !answer.destroyed && !answer.writableEnded) answer.end();
      };
      from.on('data', (part: Buffer) => {
        pass(part);
        settle?.();
      });
      from.on('end', () => {
        over = true;
        settle?.();
      });
      answer.on('drain', () => {
        full = false;
        settle?.();
      });
      settle();
      answers.set(handle, {
        stopped: () => rest !== undefined && !answer.destroyed,
        release(more = Number.POSITIVE_INFINITY) {
          limit = more;
          const kept = rest;
          rest = undefined;
          if (kept) pass(kept);
          settle?.();
        },
        open: () => !outgoing.destroyed && !from.destroyed,
      });
    });
    sent.add(outgoing);
    outgoing.on('close', () => sent.delete(outgoing));
    outgoing.on('error', drop);
    incoming.on('error', drop);
    if (held) incoming.on('data', (part: Buffer) => asked.push(part));
    answer.on('close', () => {
      if (!(held && keep)) outgoing.destroy();
      else settle?.();
    });
    incoming.pipe(outgoing);
  };
  return {
    listener,
    /** The statements whose answers are stopped, in the order their answers began. */
    held: () => [...answers].filter(([, answer]) => answer.stopped()).map(([handle]) => handle),
    /** Holds the next answers too. */
    arm(more: number) {
      toHold = more;
    },
    release: (handle: string, lines?: number) => answers.get(handle)?.release(lines),
    open: (handle: string) => answers.get(handle)?.open() ?? false,
    close() {
      for (const outgoing of sent) outgoing.destroy();
    },
  };
}
