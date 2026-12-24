/** The runs of the page: it starts them, one at a time, and publishes what there is to show. */
import { type createClient, RunRefused } from '@grax/client';
import { WireError } from '@grax/wire';
import { type Words, words } from '../format/words.ts';

/** The most results the page keeps. */
export const KEPT = 10;

export interface Entry {
  id: number;
  statement: string;
  /** How it ended; none while it runs. */
  end?: Words;
}

export interface Snapshot {
  /** The newest first. */
  entries: readonly Entry[];
  running: boolean;
  /** Said of the last press that made no result. */
  refused: string;
  /** Said once a result has been let go. */
  removed: string;
}

export function createController({ start }: Pick<ReturnType<typeof createClient>, 'start'>) {
  let shown: Snapshot = { entries: [], running: false, refused: '', removed: '' };
  let ids = 0;
  const listeners = new Set<() => void>();
  const publish = (next: Partial<Snapshot>) => {
    const entries = next.entries ?? shown.entries;
    shown = { ...shown, ...next, entries, running: entries.some(({ end }) => !end) };
    for (const listener of listeners) listener();
  };

  return {
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    get: () => shown,
    /**
     * Sends the statement, once, as it is. While one is running nothing is sent: it cannot be
     * stopped yet, and a second press must not write twice.
     */
    run(statement: string) {
      if (shown.running) return;
      let done: ReturnType<typeof start>['done'];
      try {
        // The rows are counted and shown by a later build.
        const sink = { header() {}, rows() {} };
        ({ done } = start({ statement, mode: 'auto' }, sink));
      } catch (error) {
        if (error instanceof RunRefused) {
          publish({
            refused:
              'Three runs still take up the places for requests, the most this page allows. Wait.',
          });
        } else if (error instanceof WireError) {
          publish({ refused: 'Not sent: the statement is too large or cannot be sent.' });
        } else throw error;
        return;
      }
      const id = ++ids;
      const entries = [{ id, statement }, ...shown.entries];
      // Only the newest can be running: what goes is finished.
      const removed =
        entries.length > KEPT ? `The oldest result was removed. This page keeps ${KEPT}.` : '';
      publish({ entries: entries.slice(0, KEPT), refused: '', removed: removed || shown.removed });
      void done.then((result) => {
        const end = words(result);
        publish({
          entries: shown.entries.map((entry) => (entry.id === id ? { ...entry, end } : entry)),
        });
      });
    },
  };
}

export type Controller = ReturnType<typeof createController>;
