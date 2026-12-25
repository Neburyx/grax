/**
 * What the Overview shows: the last answer of `/health` and of `/metrics`, each on its own. A read
 * that fails drops what its source showed before, so that nothing old is shown as current.
 */
import { type Metrics, parseMetrics, readHealth, readMetricsText } from '@grax/client';
import type { Health } from '@grax/wire';
import { isStale, outdate } from './admin.ts';

/** Why a source has nothing to show. */
export type Why = 'network' | 'refused' | 'malformed' | 'too-large' | 'overdue' | 'aborted';

export type Source<T> =
  | { readonly state: 'unread' }
  | { readonly state: 'failed'; readonly why: Why }
  | { readonly state: 'read'; readonly value: T };

export interface Overview {
  readonly health: Source<Health>;
  readonly metrics: Source<Metrics>;
}

const listeners = new Set<() => void>();
let current: Overview = { health: { state: 'unread' }, metrics: { state: 'unread' } };
/** The number of the newest read, so that an older answer cannot replace a newer one. */
let newest = 0;

export const get = (): Overview => current;

export function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

function publish(part: Partial<Overview>): void {
  current = { ...current, ...part };
  for (const listener of listeners) listener();
}

const failed = (why: Why) => ({ state: 'failed', why }) as const;

async function health(mine: number): Promise<boolean> {
  const result = await readHealth();
  if (result.kind === 'version-mismatch') {
    outdate();
    return false;
  }
  if (mine !== newest) return false;
  if (result.kind === 'failed') {
    publish({ health: failed(result.failure) });
    return false;
  }
  publish({ health: { state: 'read', value: result.health } });
  return true;
}

async function metrics(mine: number): Promise<boolean> {
  const result = await readMetricsText();
  if (result.kind === 'version-mismatch') {
    outdate();
    return false;
  }
  if (mine !== newest) return false;
  if (result.kind === 'failed') {
    publish({ metrics: failed(result.failure) });
    return false;
  }
  const parsed = parseMetrics(result.text);
  if (parsed.kind !== 'read') {
    publish({ metrics: failed(parsed.kind) });
    return false;
  }
  publish({ metrics: { state: 'read', value: parsed } });
  return true;
}

/** Whether anything was read, as the refresh clock asks. */
export async function read(): Promise<boolean> {
  if (isStale()) return false;
  newest += 1;
  const done = await Promise.all([health(newest), metrics(newest)]);
  return done.includes(true);
}
