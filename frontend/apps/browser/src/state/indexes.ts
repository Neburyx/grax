/**
 * The indexes as the server last listed them, and the drops sent from this page. Only the newest read
 * asked for is taken. Memory only.
 */
import { dropIndex, type IndexChange, listIndexes } from '@grax/client';
import { encodeIndexDdlRequest, type IndexDescriptor } from '@grax/wire';
import { clock, isReadOnly, isStale, outdate } from './admin.ts';
import {
  capped,
  handOver,
  keyOf,
  lastRead,
  listRead,
  nextRead,
  onListChanged,
} from './index-link.ts';

/** `read` numbers the reads in the order they were asked for. */
export type IndexList =
  | { readonly state: 'unread' }
  | { readonly state: 'failed'; readonly read: number }
  | { readonly state: 'read'; readonly read: number; readonly indexes: readonly IndexDescriptor[] };

export interface Target {
  readonly label: string;
  readonly property: string;
}

/** The one index that a drop was asked about: another of the same name has other numbers. */
export type Asked = Target & Pick<IndexDescriptor, 'indexId' | 'generation'>;

/**
 * What there is to say of the last drop of one index. One that the server took says nothing here:
 * its job is handed over.
 *
 * `held`: nothing was sent, for Read-only. `unsendable`: nothing was sent, for the name. `changed`:
 * nothing was sent, as the list no longer holds the index that was asked about. `refused`
 * and `unknown` hold the number of the newest read asked for when the answer came: only a later one
 * says what the list holds since.
 */
export type Drop = Target &
  (
    | { readonly state: 'sending' | 'held' | 'unsendable' | 'changed' }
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
let byIndex = new Map<string, Drop>();
let lost = 0;
/** When the list was last read, in wall time. */
let readAt: number | undefined;

export const get = (): IndexList => current;
export const getDrops = (): readonly Drop[] => drops;
export const getDrop = (target: Target): Drop | undefined => byIndex.get(keyOf(target));
/** How many notes of drops with no known end had to be let go. */
export const getLost = (): number => lost;
export const lastReadAt = (): number | undefined => readAt;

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

/** Whether a request can carry this name. */
export function sendable({ label, property }: Target): boolean {
  try {
    encodeIndexDdlRequest({ label, property });
    return true;
  } catch {
    return false;
  }
}

/**
 * Whether the list, as last read, no longer holds the index asked about: gone, being dropped, or
 * another in its place. A list that could not be read says nothing of it.
 *
 * What changes after the last read cannot be seen here: that needs a drop on the server that names
 * the index's number and generation, which it does not have.
 */
export function replaced(asked: Asked): boolean {
  if (current.state !== 'read') return false;
  const found = current.indexes.find((each) => sameIndex(each, asked));
  return (
    found?.indexId !== asked.indexId ||
    found.generation !== asked.generation ||
    found.state === 'dropping'
  );
}

/** Whether it was read, as the refresh clock asks. */
export async function read(): Promise<boolean> {
  if (isStale()) return false;
  const mine = nextRead();
  const result = await listIndexes();
  if (mine !== lastRead()) return false;
  if (result.kind === 'version-mismatch') {
    outdate();
    return false;
  }
  current =
    result.kind === 'read'
      ? { state: 'read', read: mine, indexes: result.indexes }
      : { state: 'failed', read: mine };
  if (result.kind === 'read') readAt = Date.now();
  tell();
  listRead({ read: mine, ...(result.kind === 'read' && { indexes: result.indexes }) });
  return result.kind === 'read';
}

/** Nothing was sent, or the list read since shows the index gone. */
function resolved(each: Drop): boolean {
  if (each.state !== 'refused' && each.state !== 'unknown') return each.state !== 'sending';
  if (current.state !== 'read' || current.read <= each.after) return false;
  return !current.indexes.some((index) => sameIndex(index, each));
}

/** Puts what there is to say of this index first; with nothing, takes it away. */
function note(target: Target, next?: Drop): void {
  const others = drops.filter((each) => !sameIndex(each, target));
  const trimmed = capped(
    next ? [next, ...others] : others,
    resolved,
    (each) => each.state === 'sending',
  );
  drops = trimmed.kept;
  lost += trimmed.lost;
  byIndex = new Map(drops.map((each) => [keyOf(each), each]));
  tell();
}

export const dismissDrop = (target: Target): void => note(target);

/** The question about this index was closed for what the list showed: nothing was sent. */
export function withdraw({ label, property }: Target): void {
  note({ label, property }, { label, property, state: 'changed' });
}

/**
 * To be called at the confirmation. Sends the drop once, and never again by itself. Read-only and
 * the list are asked here, so that what was so when the dialog opened does not count.
 */
export async function drop(asked: Asked): Promise<void> {
  const { label, property } = asked;
  const target = { label, property };
  if (isStale()) return;
  if (getDrop(target)?.state === 'sending') return;
  if (isReadOnly()) {
    note(target, { ...target, state: 'held' });
    return;
  }
  if (replaced(asked)) {
    withdraw(target);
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
      note(target, { ...target, state: 'refused', code: answer.code, after: lastRead() });
      break;
    case 'version-mismatch':
      // Of a change, an answer of another version says nothing of what became of it.
      note(target, { ...target, state: 'unknown', after: lastRead() });
      outdate();
      return;
    default:
      note(target, { ...target, state: 'unknown', after: lastRead() });
  }
  // As after a finished job, below.
  clock.due(read);
}

// Through the clock, so that "Read at" says when what is shown was read; and only as it may read by
// itself, and only while the list is on the page.
onListChanged(() => clock.due(read));
