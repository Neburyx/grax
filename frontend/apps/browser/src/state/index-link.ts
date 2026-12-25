/**
 * Between the list of indexes (`indexes.ts`) and what follows their jobs (`index-jobs.ts`): neither
 * imports the other. A drop hands what the server took to the follower, and the follower says when
 * the list may have changed.
 */
import type { IndexChange } from '@grax/client';

/** What the server answered to a change that it took: a job to follow, or no details. */
export type Taken = Extract<IndexChange, { kind: 'accepted' | 'committed' }>;

export interface HandedJob {
  readonly kind: 'create' | 'drop';
  readonly label: string;
  readonly property: string;
  readonly answer: Taken;
}

let follower: ((job: HandedJob) => void) | undefined;
const lists = new Set<() => void>();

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

/** A job was taken or has ended. */
export function listChanged(): void {
  for (const listener of lists) listener();
}
