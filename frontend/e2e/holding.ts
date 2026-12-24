/** A relay in front of the database server that holds chosen answers back partway. */
import { type ClientRequest, type RequestListener, request } from 'node:http';

/**
 * What a held answer gets before it stops: so many of its lines, so many of its bytes, or nothing,
 * not even its headers. Of an answer cut by bytes or silent the database server's whole answer is
 * read and kept, and the page's side never gets the rest or an end.
 */
export type Cut = { lines: number } | { bytes: number } | { silent: true };

export type Holding = Cut & {
  /** The first answers to statements that are held: so many of them. */
  count?: number;
  /** Keeps the database server's connection open when the browser has left. */
  keep?: boolean;
};

interface Answer {
  stopped(): boolean;
  /** The connection from the page's side has closed before the answer ended. */
  left(): boolean;
  /** The database server's whole answer, once read: of one cut by bytes or silent. */
  upstream(): { status: number; body: string } | undefined;
  /** Passes on up to this many lines in all, and stops there. */
  release(lines?: number): void;
  /** Whether the database server's connection is still open. */
  open(): boolean;
}

/**
 * Stands between the page's server and the database server: each held answer to a statement gets
 * what its cut says and nothing more until the connection ends; one held after some lines can be
 * released. All else passes whole. A connection that fails on either side breaks the answer off.
 */
export function holding(database: string, { count = 1, keep = false, ...first }: Holding) {
  let toHold = count;
  let how: Cut = first;
  /** By the handle of the statement. */
  const answers = new Map<string, Answer>();
  /** Every request to the database server that is not over, one still without an answer too. */
  const sent = new Set<ClientRequest>();
  const listener: RequestListener = (incoming, answer) => {
    const cut = toHold > 0 && incoming.url === '/query' ? how : undefined;
    if (cut) toHold -= 1;
    const asked: Buffer[] = [];
    const drop = () => void answer.destroy();
    /** Set once a held answer has begun. */
    let settle: (() => void) | undefined;
    const headers = { ...incoming.headers, host: new URL(database).host };
    const options = { method: incoming.method, headers, agent: false };
    const outgoing = request(`${database}${incoming.url}`, options, (from) => {
      from.on('error', drop);
      const status = from.statusCode ?? 502;
      if (!cut) {
        if (!answer.destroyed) answer.writeHead(status, from.headers);
        return void from.pipe(answer);
      }
      let handle: string;
      try {
        handle = JSON.parse(Buffer.concat(asked).toString()).query_handle;
      } catch {
        // No statement to hold by: this request ends, and nothing else.
        outgoing.destroy();
        return drop();
      }
      // A silent answer's headers are never written: nothing of it goes out.
      if (!answer.destroyed && !('silent' in cut)) {
        // With its length announced, a held answer that reached it would be a whole one.
        const { 'content-length': _, ...unsized } = from.headers;
        answer.writeHead(status, unsized);
        // At once, whether or not a byte of the body may follow.
        answer.flushHeaders();
      }
      let limit = 'lines' in cut ? cut.lines : Number.POSITIVE_INFINITY;
      let passed = 0;
      /** For an answer cut by bytes or silent: how many may still go. */
      let room = 'bytes' in cut ? cut.bytes : 'silent' in cut ? 0 : undefined;
      /** Of such an answer, all that the database server has sent. */
      const whole: Buffer[] = [];
      /** What came with the last line passed on; set while the answer is stopped. */
      let rest: Buffer | undefined;
      /** Whether the browser's side takes no more for now. */
      let full = false;
      let over = false;
      const write = (part: Buffer) => {
        if (!answer.destroyed && !answer.write(part)) full = true;
      };
      const pass = (part: Buffer) => {
        if (room !== undefined) {
          whole.push(part);
          const piece = part.subarray(0, room);
          room -= piece.length;
          // Nothing at all of a silent answer: even an empty write would send its headers.
          if (piece.length > 0) write(piece);
          return;
        }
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
        // The end is passed on only once nothing is held back, and never for a cut answer.
        const ends = over && !stopped && room === undefined;
        if (ends && !answer.destroyed && !answer.writableEnded) answer.end();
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
        stopped: () => (rest !== undefined || room !== undefined) && !answer.destroyed,
        left: () => answer.destroyed && !answer.writableFinished,
        upstream: () =>
          over && room !== undefined
            ? { status, body: Buffer.concat(whole).toString() }
            : undefined,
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
    if (cut) incoming.on('data', (part: Buffer) => asked.push(part));
    answer.on('close', () => {
      if (!(cut && keep)) outgoing.destroy();
      else settle?.();
    });
    incoming.pipe(outgoing);
  };
  return {
    listener,
    /** The statements whose answers are stopped, in the order their answers began. */
    held: () => [...answers].filter(([, answer]) => answer.stopped()).map(([handle]) => handle),
    /** Holds the next answers too, and cuts them so from now on. */
    arm(more: number, next: Cut = how) {
      toHold = more;
      how = next;
    },
    release: (handle: string, lines?: number) => answers.get(handle)?.release(lines),
    open: (handle: string) => answers.get(handle)?.open() ?? false,
    left: (handle: string) => answers.get(handle)?.left() ?? false,
    upstream: (handle: string) => answers.get(handle)?.upstream(),
    close() {
      for (const outgoing of sent) outgoing.destroy();
    },
  };
}
