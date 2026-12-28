/** When what an admin page shows was read, and Refresh. */
import { useEffect, useSyncExternalStore } from 'react';
import { clock, EVERY_MS, isStale, subscribeConsole } from '../state/admin.ts';
import type { ReadOnce } from '../state/refresh.ts';

/**
 * Has the clock make this read for as long as the caller is on the page. The function must be the
 * same at every drawing: another one starts again.
 */
export function useRead(read: ReadOnce, everyMs = EVERY_MS): void {
  useEffect(() => clock.register(read, everyMs), [read, everyMs]);
}

/** The time of day, hours to 23, whatever the system's habit. */
export const timeOf = (at: number): string => new Date(at).toLocaleTimeString('en-GB');

export function Fresh() {
  const { readAt, paused } = useSyncExternalStore(clock.subscribe, clock.get, clock.get);
  const stale = useSyncExternalStore(subscribeConsole, isStale, isStale);
  const at = readAt === undefined ? undefined : timeOf(readAt);
  const since = at === undefined ? '' : ` at ${at}`;
  const said =
    paused === 'idle'
      ? `Paused${since} after 5 minutes without input`
      : paused === 'hidden'
        ? `Paused${since} while the page is hidden`
        : at === undefined
          ? ''
          : `Read${since}`;
  return (
    <div className={paused === 'idle' ? 'fresh warn' : 'fresh'}>
      <span>{said}</span>
      <button
        type="button"
        aria-disabled={stale}
        aria-describedby={stale ? 'stale' : undefined}
        // Once for a press: neither the second click of a pair nor a held key reads again.
        onClick={({ detail }) => {
          if (detail <= 1 && !stale) clock.refresh();
        }}
        onKeyDown={(event) => {
          if (event.repeat && event.key === 'Enter') event.preventDefault();
        }}
      >
        Refresh
      </button>
    </div>
  );
}
