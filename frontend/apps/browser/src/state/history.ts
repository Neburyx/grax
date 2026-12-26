/**
 * The statements this page has sent, each with how its run ended and when it was first seen. Held in
 * memory only: nothing is stored, so a reload empties it.
 */
import type { Mark } from '../format/words.ts';
import type { Controller, Entry } from './controller.ts';

export const MAX_ENTRIES = 200;
/** Of the statements together, in UTF-8. */
export const MAX_BYTES = 1024 * 1024;

/** `id` is the result's number, `at` the time in milliseconds. */
export type Listed = {
  readonly id: number;
  readonly statement: string;
  readonly mark: Mark;
  readonly at: number;
};

export type History = {
  /** Oldest first. */
  readonly entries: readonly Listed[];
  /** The oldest have been let go to hold to a limit. */
  readonly dropped: boolean;
  /** A statement was too large to be listed. */
  readonly unlisted: boolean;
};

const EMPTY: History = { entries: [], dropped: false, unlisted: false };

const listeners = new Set<() => void>();
let history = EMPTY;
/**
 * The newest result seen. It outlasts a clearing, so that nothing cleared is listed again. A page
 * has one controller, whose numbers only rise.
 */
let seen = 0;

const bytes = (text: string) => new TextEncoder().encode(text).length;
const markOf = ({ end }: Entry): Mark => end?.mark ?? 'Running';

function publish(next: History): void {
  history = next;
  for (const listener of listeners) listener();
}

/** Takes the marks of what is listed, and lists what has not been seen. */
function record(results: readonly Entry[]): void {
  const marks = new Map(results.map((result) => [result.id, markOf(result)]));
  let { entries, dropped, unlisted } = history;
  if (entries.some(({ id, mark }) => (marks.get(id) ?? mark) !== mark)) {
    entries = entries.map((entry) => ({ ...entry, mark: marks.get(entry.id) ?? entry.mark }));
  }
  let added = false;
  // In the order of their numbers, which is the order they were sent in, however the feed lists them.
  for (const result of results.toSorted((one, other) => one.id - other.id)) {
    const { id, statement } = result;
    if (id <= seen) continue;
    seen = id;
    const tooLarge = bytes(statement) > MAX_BYTES;
    unlisted ||= tooLarge;
    if (tooLarge) continue;
    entries = [...entries, { id, statement, mark: markOf(result), at: Date.now() }];
    added = true;
  }
  // Only what has been added can put the list over a limit.
  if (added) {
    let total = entries.reduce((sum, { statement }) => sum + bytes(statement), 0);
    let gone = 0;
    while (entries.length - gone > MAX_ENTRIES || total > MAX_BYTES) {
      total -= bytes(entries[gone]?.statement ?? '');
      gone++;
    }
    if (gone > 0) {
      entries = entries.slice(gone);
      dropped = true;
    }
  }
  if (entries !== history.entries || unlisted !== history.unlisted) {
    publish({ entries, dropped, unlisted });
  }
}

/** What there is now; the same object until it changes. */
export const get = (): History => history;

export function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/**
 * Follows the page's runs from now on, those it shows already included. To be called once, at page
 * start, before any run: what has left the page by then is not listed.
 */
export function watch(controller: Pick<Controller, 'get' | 'subscribe'>): () => void {
  const look = () => record(controller.get().entries);
  const stop = controller.subscribe(look);
  look();
  return stop;
}

/** Empties the list. A result that is still shown is not listed again. */
export function clear(): void {
  if (history !== EMPTY) publish(EMPTY);
}
