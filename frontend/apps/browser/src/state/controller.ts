/** The runs of the page: it starts and stops them, and publishes what there is to show. */
import { type createClient, RunRefused, type RunResult } from '@grax/client';
import { type Plan, WireError } from '@grax/wire';
import type { Table } from '../format/json.ts';
import { type Words, words } from '../format/words.ts';

/** The most results the page keeps. */
export const KEPT = 10;
/** As many runs as the client has places for. */
const PLACES = 3;
/** Said while every place is taken. */
export const FULL =
  'Three runs still take up the places for requests, the most this page allows. Wait, or stop a running one.';

export interface Entry {
  id: number;
  statement: string;
  /** How it ended; none while it runs. */
  end?: Words;
  /** The rows of an answer that came whole, if it has any. */
  table?: Table;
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
function contentOf(result: RunResult): Pick<Entry, 'table' | 'plan'> {
  if (result.kind !== 'response') return {};
  const { body } = result.response;
  if (body.kind === 'plan') return { plan: body.plan };
  if (body.kind !== 'rows' && body.kind !== 'write') return {};
  if (body.columns.length === 0 || body.rows.length === 0) return {};
  return { table: { columns: body.columns, rows: body.rows } };
}

export function createController({ start }: Pick<ReturnType<typeof createClient>, 'start'>) {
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
  const publish = (next: Partial<Snapshot>) => {
    shown = { ...shown, ...next, full: places >= PLACES };
    for (const listener of listeners) listener();
  };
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
      try {
        // The rows are counted and shown by a later build.
        const sink = { header() {}, rows() {} };
        made = start({ statement, mode: 'auto' }, sink);
      } catch (error) {
        if (error instanceof RunRefused) publish({ refused: FULL });
        else if (error instanceof WireError) {
          publish({ refused: 'Not sent: the statement is too large or cannot be sent.' });
        } else throw error;
        return;
      }
      places++;
      const id = ++ids;
      stops.set(id, made.stop);
      const entries: Entry[] = [{ id, statement }, ...shown.entries];
      // The oldest that has ended goes: with three places at most, there is always one.
      const over = entries.length > KEPT;
      if (over) {
        entries.splice(
          entries.findLastIndex(({ end }) => end),
          1,
        );
      }
      const removed = over
        ? `The oldest result was removed. This page keeps ${KEPT}.`
        : shown.removed;
      publish({ entries, refused: '', removed });
      void made.done.then((result) => {
        stops.delete(id);
        const end = words(result);
        change(id, () => ({ id, statement, end, ...contentOf(result) }));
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
  };
}

export type Controller = ReturnType<typeof createController>;
