/**
 * The indexes as the server last listed them, and the drops sent from this page. Only the newest read
 * asked for is taken. Memory only.
 */
import { dropIndex, type IndexChange, listIndexes } from '@grax/client';
import type { IndexDescriptor } from '@grax/wire';
import { clock, isReadOnly, isStale, outdate } from './admin.ts';
import { handOver, onListChanged } from './index-link.ts';

/** `read` numbers the reads in the order they were asked for. */
export type IndexList =
  | { readonly state: 'unread' }
  | { readonly state: 'failed'; readonly read: number }
  | { readonly state: 'read'; readonly read: number; readonly indexes: readonly IndexDescriptor[] };

export interface Target {
  readonly label: string;
  readonly property: string;
}

/**
 * What there is to say of the last drop of one index. One that the server took says nothing here:
 * its job is handed over.
 *
 * `held`: nothing was sent, for Read-only. `unsendable`: nothing was sent, for the name. `refused`
 * and `unknown` hold the number of the newest read asked for when the answer came: only a later one
 * says what the list holds since.
 */
export type Drop = Target &
  (
    | { readonly state: 'sending' | 'held' | 'unsendable' }
    | {
        readonly state: 'refused';
        readonly code: Extract<IndexChange, { kind: 'refused' }>['code'];
        readonly after: number;
      }
    | { readonly state: 'unknown'; readonly after: number }
  );

const listeners = new Set<() => void>();
let current: IndexList = { state: 'unread' };
/** The newest first; the same array until it changes. */
let drops: readonly Drop[] = [];
let asked = 0;

export const get = (): IndexList => current;
export const getDrops = (): readonly Drop[] => drops;

export function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

function tell(): void {
  for (const listener of listeners) listener();
}

export const sameIndex = (one: Target, other: Target): boolean =>
  one.label === other.label && one.property === other.property;

/** Whether it was read, as the refresh clock asks. */
export async function read(): Promise<boolean> {
  if (isStale()) return false;
  asked += 1;
  const mine = asked;
  const result = await listIndexes();
  if (mine !== asked) return false;
  if (result.kind === 'version-mismatch') {
    outdate();
    return false;
  }
  current =
    result.kind === 'read'
      ? { state: 'read', read: mine, indexes: result.indexes }
      : { state: 'failed', read: mine };
  tell();
  return result.kind === 'read';
}

/** Puts what there is to say of this index first; with nothing, takes it away. */
function note(target: Target, next?: Drop): void {
  const others = drops.filter((each) => !sameIndex(each, target));
  drops = next ? [next, ...others] : others;
  tell();
}

/**
 * To be called at the confirmation. Sends the drop once, and never again by itself. Read-only is
 * asked for here, so that what was so when the dialog opened does not count.
 */
export async function drop({ label, property }: Target): Promise<void> {
  const target = { label, property };
  if (isStale()) return;
  if (drops.some((each) => each.state === 'sending' && sameIndex(each, target))) return;
  if (isReadOnly()) {
    note(target, { ...target, state: 'held' });
    return;
  }
  note(target, { ...target, state: 'sending' });
  const answer = await dropIndex(label, property);
  switch (answer.kind) {
    case 'accepted':
    case 'committed':
      note(target);
      handOver({ kind: 'drop', label, property, answer });
      return;
    case 'invalid-name':
      note(target, { ...target, state: 'unsendable' });
      return;
    case 'refused':
      note(target, { ...target, state: 'refused', code: answer.code, after: asked });
      break;
    case 'version-mismatch':
      // Of a change, an answer of another version says nothing of what became of it.
      note(target, { ...target, state: 'unknown', after: asked });
      outdate();
      return;
    default:
      note(target, { ...target, state: 'unknown', after: asked });
  }
  // As after a finished job, below.
  clock.refresh();
}

// Through the clock, as Refresh is, so that "Read at" says when what is shown was read.
onListChanged(() => clock.refresh());
