/**
 * Between the list of indexes (`indexes.ts`) and what follows their jobs (`index-jobs.ts`): neither
 * imports the other. A drop hands what the server took to the follower, the follower says when the
 * list may have changed, and each read of the list is told to it.
 */
import type { IndexChange } from '@grax/client';
import type { IndexDescriptor } from '@grax/wire';

/** What the server answered to a change that it took: a job to follow, or no details. */
export type Taken = Extract<IndexChange, { kind: 'accepted' | 'committed' }>;

export interface HandedJob {
  readonly kind: 'create' | 'drop';
  readonly label: string;
  readonly property: string;
  readonly answer: Taken;
}

/** One index, by its name. */
export const keyOf = ({ label, property }: { label: string; property: string }): string =>
  JSON.stringify([label, property]);

/** A read of the list that has ended and was not superseded; no indexes where it failed. */
export interface ListRead {
  readonly read: number;
  readonly indexes?: readonly IndexDescriptor[];
}

let follower: ((job: HandedJob) => void) | undefined;
const lists = new Set<() => void>();
const readers = new Set<(read: ListRead) => void>();
let asked = 0;

/** Numbers the reads of the list in the order they are asked for. */
export const nextRead = (): number => {
  asked += 1;
  return asked;
};
/** The number of the newest read asked for: only a later one says what the list holds since now. */
export const lastRead = (): number => asked;

export const onListRead = (listener: (read: ListRead) => void): void => void readers.add(listener);

export function listRead(read: ListRead): void {
  for (const listener of readers) listener(read);
}

/** The most notes kept of one kind of change. */
export const MAX_NOTES = 100;

/**
 * The newest `MAX_NOTES` of them. Past that the oldest resolved one goes; only where there is none,
 * the oldest of which nothing is on its way, and `lost` counts it so that the page can say so.
 */
export function capped<T>(
  newest: readonly T[],
  resolved: (note: T) => boolean,
  sending: (note: T) => boolean = () => false,
): { kept: T[]; lost: number } {
  const kept = [...newest];
  let lost = 0;
  while (kept.length > MAX_NOTES) {
    let at = kept.findLastIndex(resolved);
    if (at < 0) {
      at = kept.findLastIndex((note) => !sending(note));
      if (at < 0) break;
      lost += 1;
    }
    kept.splice(at, 1);
  }
  return { kept, lost };
}

/** For the follower, once. */
export function takeJobs(take: (job: HandedJob) => void): void {
  follower = take;
}

export const handOver = (job: HandedJob): void => follower?.(job);

/** For the list: told when it is worth reading again. */
export function onListChanged(listener: () => void): () => void {
  lists.add(listener);
  return () => {
    lists.delete(listener);
  };
}

/** A change was answered, or a job has ended. */
export function listChanged(): void {
  for (const listener of lists) listener();
}
