/** The runs of the page: it starts and stops them, keeps their rows and publishes what there is. */
import { type createClient, DEFAULT_DEADLINE_MS, RunRefused, type RunResult } from '@grax/client';
import { type Cell, type Plan, WireError } from '@grax/wire';
import type { Table } from '../format/json.ts';
import { type Sent, type Words, words } from '../format/words.ts';

/** The most results the page keeps. */
export const KEPT = 10;
/** As many runs as the client has places for. */
const PLACES = 3;
/** The most bytes of streamed headers and rows that the results keep between them. */
export const CAP = 150 * 1024 * 1024;
const TRIMMED =
  'The oldest streamed results were removed. This page keeps at most 150 MiB of streamed result data.';
/** How every statement is sent: the client asks for its default deadline where none is given. */
const SENT: Sent = { mode: 'auto', deadlineMs: DEFAULT_DEADLINE_MS };
/** Said while every place is taken. */
export const FULL =
  'Three runs still take up the places for requests, the most this page allows. Wait, or stop a running one.';

export interface Entry {
  id: number;
  statement: string;
  /** How it ended; none while it runs. */
  end?: Words;
  /** Its columns and rows, if it has any rows. */
  table?: Table;
  /** How many of the table's rows are there to be read: a running one may hold more. */
  count?: number;
  /** The plan an `EXPLAIN` or a `PROFILE` answered with. */
  plan?: Plan;
  /** Stop has been asked for, and it has not ended yet. */
  stopping?: boolean;
}

export interface Snapshot {
  /** The newest first. */
  entries: readonly Entry[];
  /** Whether a press would send nothing: every place is taken. */
  full: boolean;
  /** Said of the last press that made no result. */
  refused: string;
  /** Said once a result has been let go. */
  removed: string;
}

/** What there is to show of a whole answer, and nothing else of it. */
function contentOf(result: RunResult): Pick<Entry, 'table' | 'count' | 'plan'> {
  if (result.kind !== 'response') return {};
  const { body } = result.response;
  if (body.kind === 'plan') return { plan: body.plan };
  if (body.kind !== 'rows' && body.kind !== 'write') return {};
  if (body.columns.length === 0 || body.rows.length === 0) return {};
  return { table: { columns: body.columns, rows: body.rows }, count: body.rows.length };
}

/** What has arrived of a streamed answer. The rows are only ever added to. */
interface Stream {
  table: Table;
  bytes: number;
}

const streamed = ({ table }: Stream) =>
  table.rows.length > 0 ? { table, count: table.rows.length } : {};

/** `frame` calls what it is given before the page is next drawn. */
export function createController(
  { start }: Pick<ReturnType<typeof createClient>, 'start'>,
  frame: (draw: () => void) => void,
) {
  let shown: Snapshot = { entries: [], full: false, refused: '', removed: '' };
  let ids = 0;
  /**
   * The runs that are not released, a removed or ended one too. A run gives up its place here only
   * after the client has, so this is never under the client's own count.
   */
  let places = 0;
  /** Of each run that has not ended and has not been told to stop. */
  const stops = new Map<number, () => void>();
  const listeners = new Set<() => void>();
  /** Of each result in the page that was streamed. */
  const streams = new Map<number, Stream>();
  /** The results whose rows have arrived since the last publication. */
  const fresh = new Set<number>();
  let asked = false;
  const withRows = (entry: Entry): Entry => {
    const stream = fresh.has(entry.id) ? streams.get(entry.id) : undefined;
    return stream ? { ...entry, ...streamed(stream) } : entry;
  };
  /** Rows that wait for a frame are published with it. */
  const publish = (next: Partial<Snapshot>) => {
    const entries = next.entries ?? shown.entries;
    const current = fresh.size > 0 ? entries.map(withRows) : entries;
    fresh.clear();
    shown = { ...shown, ...next, entries: current, full: places >= PLACES };
    for (const listener of listeners) listener();
  };
  const drop = (id: number) => {
    streams.delete(id);
    fresh.delete(id);
  };
  /**
   * The oldest ended results that hold streamed bytes go while there are too many of them. A running
   * one stays: three of them hold at most the whole cap, by the client's own bounds.
   */
  const trim = () => {
    let total = 0;
    for (const { bytes } of streams.values()) total += bytes;
    const entries = [...shown.entries];
    while (total > CAP) {
      const at = entries.findLastIndex(({ id, end }) => end && streams.has(id));
      const oldest = entries[at];
      if (!oldest) break;
      total -= streams.get(oldest.id)?.bytes ?? 0;
      drop(oldest.id);
      entries.splice(at, 1);
    }
    if (entries.length < shown.entries.length) publish({ entries, removed: TRIMMED });
  };
  /** Publishes at the next frame what has arrived for a result. */
  const later = (id: number) => {
    fresh.add(id);
    if (asked) return;
    asked = true;
    frame(() => {
      asked = false;
      if (fresh.size > 0) publish({});
    });
  };
  /** Takes what a run streams: all of it is done when a call returns, as the client requires. */
  const sinkOf = (id: number) => ({
    header(columns: string[], bytes: number) {
      streams.set(id, { table: { columns, rows: [] }, bytes });
      trim();
    },
    rows(rows: Cell[][], bytesPerRow: number[]) {
      const stream = streams.get(id);
      if (!stream) return;
      for (const row of rows) stream.table.rows.push(row);
      for (const bytes of bytesPerRow) stream.bytes += bytes;
      later(id);
      trim();
    },
  });
  const change = (id: number, to: (entry: Entry) => Entry) =>
    publish({ entries: shown.entries.map((entry) => (entry.id === id ? to(entry) : entry)) });

  return {
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    get: () => shown,
    /** Sends the statement, once, as it is. While every place is taken nothing is sent. */
    run(statement: string) {
      if (places >= PLACES) return;
      let made: ReturnType<typeof start>;
      const id = ids + 1;
      try {
        made = start({ statement, mode: SENT.mode }, sinkOf(id));
      } catch (error) {
        if (error instanceof RunRefused) publish({ refused: FULL });
        else if (error instanceof WireError) {
          publish({ refused: 'Not sent: the statement is too large or cannot be sent.' });
        } else throw error;
        return;
      }
      places++;
      ids = id;
      stops.set(id, made.stop);
      const entries: Entry[] = [{ id, statement }, ...shown.entries];
      // The oldest that has ended goes: with three places at most, there is always one.
      const over = entries.length > KEPT;
      if (over) {
        const at = entries.findLastIndex(({ end }) => end);
        for (const gone of entries.splice(at, 1)) drop(gone.id);
      }
      const removed = over
        ? `The oldest result was removed. This page keeps ${KEPT}.`
        : shown.removed;
      publish({ entries, refused: '', removed });
      void made.done.then((result) => {
        stops.delete(id);
        const stream = streams.get(id);
        const end = words(result, SENT, stream?.table.rows.length ?? 0);
        fresh.delete(id);
        const content = stream ? streamed(stream) : contentOf(result);
        // A header alone is nothing to keep, and its bytes are not to count.
        if (stream?.table.rows.length === 0) streams.delete(id);
        change(id, () => ({ id, statement, end, ...content }));
      });
      void made.released.then(() => {
        places--;
        publish({});
      });
    },
    /** Asks once to stop the run, which ends as the server and the client then say. */
    stop(id: number) {
      const stop = stops.get(id);
      if (!stop) return;
      stops.delete(id);
      stop();
      change(id, (entry) => ({ ...entry, stopping: true }));
    },
    /**
     * Lets an ended result go. Nothing is asked of its run: a cancel that may still be out goes on,
     * and the run keeps its place until it is released.
     */
    close(id: number) {
      if (!shown.entries.some((entry) => entry.id === id && entry.end)) return;
      drop(id);
      publish({ entries: shown.entries.filter((entry) => entry.id !== id) });
    },
  };
}

export type Controller = ReturnType<typeof createController>;
