/** The runs of the page: it starts and stops them, keeps their rows and publishes what there is. */
import { type createClient, DEFAULT_DEADLINE_MS, RunRefused, type RunResult } from '@grax/client';
import { type Cell, type Plan, WireError } from '@grax/wire';
import type { Table } from '../format/json.ts';
import { VERSIONS, type Words, words } from '../format/words.ts';
import type { Read } from './params.ts';
import { profiles } from './profile.ts';

/** The most results the page keeps. */
export const KEPT = 10;
/** As many runs as the client has places for. */
const PLACES = 3;
/** The most bytes of streamed headers and rows that the results keep between them. */
export const CAP = 150 * 1024 * 1024;
const TRIMMED =
  'The oldest streamed results were removed. This page keeps at most 150 MiB of streamed result data.';
/** Where the switch "Read-only" is kept, for the tab. */
const READ_ONLY = 'read-only';
/** Said while every place is taken. */
export const FULL =
  'Three runs still take up the places for requests, the most this page allows. Wait, or stop a running one.';

export interface Entry {
  id: number;
  statement: string;
  /** It was sent in read mode. */
  readOnly?: true;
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
  /** Whether the next run is sent in read mode. */
  readOnly: boolean;
  /** The time limit of the next run, if it may write: the usual one but for a run that it was raised for. */
  limitMs: number;
  /** The server speaks another wire version: nothing more is sent until the page is loaded again. */
  stale: boolean;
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

/** The storage of the tab. Asking for it can throw, as using it can. */
type Kept = () => Pick<Storage, 'getItem' | 'setItem'> | undefined;

/** Off where nothing is kept, and where the storage is not to be had. */
function kept(storage: Kept): boolean {
  try {
    return storage()?.getItem(READ_ONLY) === 'on';
  } catch {
    return false;
  }
}

/** `frame` calls what it is given before the page is next drawn. */
export function createController(
  { start }: Pick<ReturnType<typeof createClient>, 'start'>,
  frame: (draw: () => void) => void,
  storage: Kept = () => undefined,
) {
  let shown: Snapshot = {
    entries: [],
    full: false,
    refused: '',
    removed: '',
    readOnly: kept(storage),
    stale: false,
    limitMs: DEFAULT_DEADLINE_MS,
  };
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

  /** What the answer to its cancel said of a result, once, if the result is still there. */
  const outdated = (entry: Entry): Entry =>
    !entry.end || entry.end.said.includes(VERSIONS)
      ? entry
      : { ...entry, end: { ...entry.end, said: [...entry.end.said, VERSIONS] } };

  return {
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    get: () => shown,
    /**
     * Sends the statement, once, as it is, with its parameters. Not while every place is taken, nor
     * once stale.
     */
    run(statement: string, params?: Map<string, Cell>) {
      if (shown.stale || places >= PLACES) return;
      let made: ReturnType<typeof start>;
      const id = ids + 1;
      // Where it was not raised, the client's own default is left to hold.
      const raised = shown.limitMs !== DEFAULT_DEADLINE_MS && { deadlineMs: shown.limitMs };
      const mode = shown.readOnly ? 'read' : 'auto';
      try {
        made = start({ statement, mode, ...(params && { params }), ...raised }, sinkOf(id));
      } catch (error) {
        if (error instanceof RunRefused) publish({ refused: FULL });
        else if (error instanceof WireError) {
          const refused =
            'Not sent: the statement or its parameters are too large or cannot be sent.';
          publish({ refused });
        } else throw error;
        return;
      }
      places++;
      ids = id;
      stops.set(id, made.stop);
      const first: Entry = { id, statement, ...(made.mode === 'read' && { readOnly: true }) };
      const entries: Entry[] = [first, ...shown.entries];
      // The oldest that has ended goes: with three places at most, there is always one.
      const over = entries.length > KEPT;
      if (over) {
        const at = entries.findLastIndex(({ end }) => end);
        for (const gone of entries.splice(at, 1)) drop(gone.id);
      }
      const removed = over
        ? `The oldest result was removed. This page keeps ${KEPT}.`
        : shown.removed;
      // A raised limit is for one run, and this was it.
      publish({ entries, refused: '', removed, limitMs: DEFAULT_DEADLINE_MS });
      void made.done.then((result) => {
        stops.delete(id);
        const stream = streams.get(id);
        const end = words(result, made, stream?.table.rows.length ?? 0);
        fresh.delete(id);
        const content = stream ? streamed(stream) : contentOf(result);
        // A header alone is nothing to keep, and its bytes are not to count.
        if (stream?.table.rows.length === 0) streams.delete(id);
        const entries = shown.entries.map((entry) =>
          entry.id === id ? { ...first, end, ...content } : entry,
        );
        publish({ entries, stale: shown.stale || result.kind === 'version-mismatch' });
      });
      void made.released.then(({ cancel }) => {
        places--;
        if (cancel !== 'version-mismatch') return publish({});
        const entries = shown.entries.map((entry) => (entry.id === id ? outdated(entry) : entry));
        publish({ entries, stale: true });
      });
    },
    /** Holds for the runs that follow; one already sent stays as it was. */
    setReadOnly(readOnly: boolean) {
      try {
        storage()?.setItem(READ_ONLY, readOnly ? 'on' : 'off');
      } catch {
        // Not kept: the switch still holds while the page does.
      }
      // A read takes no limit of the user's: what was chosen is not kept for later.
      publish({ readOnly, ...(readOnly && { limitMs: DEFAULT_DEADLINE_MS }) });
    },
    /** The server has been found to speak another wire version, by another than a run. */
    outdate() {
      publish({ stale: true });
    },
    setLimit(limitMs: number) {
      publish({ limitMs });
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

/**
 * A press of Run. The parameters are read here, once, and are what is sent, also where `PROFILE` is
 * first asked about: then `asked.run` sends.
 */
export function press(
  controller: Pick<Controller, 'get' | 'run'>,
  statement: string,
  read: () => Read,
): { problem?: string; asked?: { statement: string; run: () => void } } {
  const { full, stale, readOnly } = controller.get();
  if (full || stale) return {};
  const taken = read();
  if (taken.problem !== undefined) return { problem: taken.problem };
  const run = () => controller.run(statement, taken.params);
  // Read mode can write nothing, so there is nothing to ask about.
  if (!readOnly && profiles(statement)) return { asked: { statement, run } };
  run();
  return {};
}
