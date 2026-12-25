/**
 * The schema of the database, for completion and its drawer. Only the newest read asked for is
 * taken: asking again gives up the one before it.
 */
import { readSchema } from '@grax/client';
import type { Schema } from '@grax/wire';
import type { Mark } from '../format/words.ts';
import type { Controller } from './controller.ts';

export type Read =
  { readonly state: 'unread' | 'failed' } | ({ readonly state: 'read' } & Readonly<Schema>);

const UNREAD: Read = Object.freeze({ state: 'unread' });
const FAILED: Read = Object.freeze({ state: 'failed' });
/**
 * The ends of a run after which it is read again by itself. A `PROFILE` of a write, and a run whose
 * outcome is unknown, may have added names too: for those, `reload` is there to be asked.
 */
const CHANGED: ReadonlySet<Mark> = new Set<Mark>(['Saved', 'Saved, no details']);

const listeners = new Set<() => void>();
let current: Read = UNREAD;
let asked: AbortController | undefined;
/** The page's runs, once watched: whether the page is stale is theirs to say. */
let runs: Pick<Controller, 'get' | 'subscribe' | 'outdate'> | undefined;

function tell(): void {
  for (const listener of listeners) listener();
}

function publish(next: Read): void {
  current = next;
  tell();
}

/** What there is now; the same object until it changes. */
export const get = (): Read => current;

/** Whether the server has been found to speak another version: nothing is asked of it again. */
export const isStale = (): boolean => runs?.get().stale === true;

/** Told when what there is changes, and when the page becomes stale. */
export function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** Asks for it again. What there is stays until the answer is there. */
export function reload(): void {
  if (isStale()) return;
  asked?.abort();
  const mine = new AbortController();
  asked = mine;
  void readSchema(mine.signal).then((result) => {
    // Given up for a newer one, whose answer is the one that counts.
    if (mine.signal.aborted) return;
    if (result.kind === 'read') publish({ state: 'read', ...result.schema });
    else if (result.kind === 'version-mismatch') runs?.outdate();
    else publish(FAILED);
  });
}

/**
 * Reads it at page start and again after the runs that may have changed it. To be called once,
 * before any run.
 */
export function watch(controller: Pick<Controller, 'get' | 'subscribe' | 'outdate'>): () => void {
  runs = controller;
  let stale = isStale();
  /** The results that it has been read again for. */
  const done = new Set<number>();
  const stop = controller.subscribe(() => {
    if (isStale() !== stale) {
      stale = !stale;
      tell();
    }
    let changed = false;
    for (const { id, end } of controller.get().entries) {
      if (!end || !CHANGED.has(end.mark) || done.has(id)) continue;
      done.add(id);
      changed = true;
    }
    if (changed) reload();
  });
  reload();
  return () => {
    stop();
    asked?.abort();
  };
}

const NONE: readonly string[] = [];
const NAMES = Object.freeze({ labels: NONE, relationshipTypes: NONE, propertyKeys: NONE });
/** What completion may offer. */
export const names = (): typeof NAMES => (current.state === 'read' ? current : NAMES);
