/**
 * The saved queries, kept on the device under one key of this origin's `localStorage`: each a name
 * and a statement. The stored text is read again each time, as another tab writes it too.
 */
export const MAX_ENTRIES = 200;
/** Of the names and statements together, in UTF-8. */
export const MAX_BYTES = 1024 * 1024;

const KEY = 'saved';
const VERSION = 1;

export type Query = { readonly name: string; readonly statement: string };

/** `damaged`: something is stored that is not a list of ours. `blocked`: nothing can be read. */
export type Saved = {
  /** Oldest first. */
  readonly queries: readonly Query[];
  readonly trouble?: 'damaged' | 'blocked';
};

/** `not-written`: the browser did not take the write, as when its store is full. */
export type RemoveResult = 'removed' | 'damaged' | 'blocked' | 'not-written';
export type SaveResult =
  'saved' | 'already' | 'too-many' | 'too-large' | 'damaged' | 'blocked' | 'not-written';

const EMPTY: Saved = { queries: [] };
const DAMAGED: Saved = { queries: [], trouble: 'damaged' };
const BLOCKED: Saved = { queries: [], trouble: 'blocked' };

const listeners = new Set<() => void>();
let last: { text: string; saved: Saved } | undefined;

const bytes = (queries: readonly Query[]) => {
  const encoder = new TextEncoder();
  const length = (text: string) => encoder.encode(text).length;
  return queries.reduce((sum, { name, statement }) => sum + length(name) + length(statement), 0);
};

const same = (a: Query, b: Query) => a.name === b.name && a.statement === b.statement;

/** A name and a statement, both strings, and nothing else. */
function isQuery(value: unknown): value is Query {
  const { name, statement, ...others } = (value ?? {}) as Record<string, unknown>;
  return (
    typeof name === 'string' && typeof statement === 'string' && Object.keys(others).length === 0
  );
}

/** A list over a limit was not written here, and one with more members would lose them if it were. */
function parse(text: string): Saved {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return DAMAGED;
  }
  const { v, queries, ...others } = (value ?? {}) as Record<string, unknown>;
  const ours =
    v === VERSION &&
    Object.keys(others).length === 0 &&
    Array.isArray(queries) &&
    queries.length <= MAX_ENTRIES &&
    queries.every(isQuery) &&
    bytes(queries) <= MAX_BYTES;
  return ours ? { queries } : DAMAGED;
}

/** What is stored now; the same object for as long as the stored text is the same. */
export function get(): Saved {
  let text: string | null;
  try {
    text = localStorage.getItem(KEY);
  } catch {
    return BLOCKED;
  }
  if (text === null) return EMPTY;
  if (last?.text !== text) last = { text, saved: parse(text) };
  return last.saved;
}

function tell(): void {
  for (const listener of listeners) listener();
}

function write(queries: readonly Query[]): boolean {
  try {
    localStorage.setItem(KEY, JSON.stringify({ v: VERSION, queries }));
  } catch {
    return false;
  }
  tell();
  return true;
}

/** `already`: this name is saved with this statement. */
export function save(name: string, statement: string): SaveResult {
  const { queries, trouble } = get();
  if (trouble) return trouble;
  const query = { name, statement };
  if (queries.some((other) => same(other, query))) return 'already';
  if (queries.length >= MAX_ENTRIES) return 'too-many';
  const next = [...queries, query];
  if (bytes(next) > MAX_BYTES) return 'too-large';
  return write(next) ? 'saved' : 'not-written';
}

/** Removes the first that is this name and statement; one that is not there counts as removed. */
export function remove(entry: Query): RemoveResult {
  const { queries, trouble } = get();
  if (trouble) return trouble;
  const at = queries.findIndex((query) => same(query, entry));
  if (at < 0) return 'removed';
  const next = queries.toSpliced(at, 1);
  return write(next) ? 'removed' : 'not-written';
}

/** Removes what is stored, whatever it is: the one way a damaged list goes. */
export function clear(): boolean {
  try {
    localStorage.removeItem(KEY);
  } catch {
    return false;
  }
  tell();
  return true;
}

/** Hears of each change made here, and of another tab's: its write, or its clearing of everything. */
export function subscribe(listener: () => void): () => void {
  const stored = (event: StorageEvent) => {
    if (event.key === KEY || event.key === null) listener();
  };
  listeners.add(listener);
  addEventListener('storage', stored);
  return () => {
    listeners.delete(listener);
    removeEventListener('storage', stored);
  };
}
