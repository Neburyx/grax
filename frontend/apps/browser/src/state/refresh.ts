/**
 * When what a page shows is read again by itself: not while the page is hidden, and not once nobody
 * has used it for a while. A read asked for by hand is always made.
 *
 * It listens to nothing: whoever draws the page tells it of input and of a change of visibility.
 */

/** From this long after the last input, nothing is read by itself. */
export const IDLE_MS = 300_000;

export interface Clock {
  /** Wall time, which goes on while the machine sleeps and can be set back. */
  now: () => number;
  /** Time that only goes forward, and may stand still while the machine sleeps. */
  monotonic: () => number;
  visible: () => boolean;
  /** Runs `run` once after `ms`, unless cancelled first. */
  later: (run: () => void, ms: number) => () => void;
}

export interface Fresh {
  /** In wall time: the oldest of the last successes of the registrations that have had one. */
  readonly readAt?: number;
  /** Why nothing is being read by itself. */
  readonly paused?: 'hidden' | 'idle';
}

/**
 * Whether something was read; where what is shown is older than the end of the read, the wall time
 * of the oldest of it. It must settle within a bounded time, by a deadline of its own: until it does,
 * its registration is not read again, by itself or by hand.
 */
export type ReadOnce = () => Promise<boolean | number>;

interface Registration {
  readonly read: ReadOnce;
  readonly everyMs: number;
  /** When it last succeeded. */
  readAt: number | undefined;
  /** Ends the wait for the next read. */
  cancel: (() => void) | undefined;
  reading: boolean;
  /** A read fell due when none was allowed. */
  due: boolean;
  /** A read was asked for by hand during one that was already on its way. */
  again: boolean;
  /** What it shows may have changed during a read: another is due once it is allowed. */
  owed: boolean;
  stopped: boolean;
}

export function createRefresh({ now, monotonic, visible, later }: Clock) {
  const registrations = new Set<Registration>();
  const listeners = new Set<() => void>();
  let inputAt = { wall: now(), monotonic: monotonic() };
  let current: Fresh = Object.freeze({});
  /** Ends the wait for the moment the page becomes idle. */
  let cancelIdle: (() => void) | undefined;

  // The larger of the two: sleep shows only in wall time, and a clock set back only in the other.
  const unused = () => Math.max(now() - inputAt.wall, monotonic() - inputAt.monotonic);

  function paused(): Fresh['paused'] {
    if (!visible()) return 'hidden';
    return unused() >= IDLE_MS ? 'idle' : undefined;
  }

  /** No newer than any of what is shown; one that never succeeded shows nothing. */
  function oldest(): number | undefined {
    let found: number | undefined;
    for (const { readAt } of registrations) {
      if (readAt !== undefined && (found === undefined || readAt < found)) found = readAt;
    }
    return found;
  }

  function publish(): void {
    const readAt = oldest();
    const why = paused();
    if (current.readAt === readAt && current.paused === why) return;
    current = Object.freeze({
      ...(readAt === undefined ? {} : { readAt }),
      ...(why === undefined ? {} : { paused: why }),
    });
    for (const listener of listeners) listener();
  }

  /** Waits for the idle moment, so that it is told even when no read falls there. */
  function watchIdle(): void {
    if (cancelIdle || registrations.size === 0) return;
    const left = IDLE_MS - unused();
    if (left <= 0) return;
    cancelIdle = later(() => {
      cancelIdle = undefined;
      publish();
      watchIdle();
    }, left);
  }

  function start(one: Registration): void {
    one.cancel?.();
    one.cancel = undefined;
    one.due = false;
    one.owed = false;
    one.reading = true;
    const ended = (read: boolean | number) => {
      one.reading = false;
      if (one.stopped) return;
      if (read !== false) one.readAt = read === true ? now() : read;
      if (one.again) {
        one.again = false;
        start(one);
      } else if (one.owed) {
        one.owed = false;
        one.due = true;
      } else {
        one.cancel = later(() => {
          one.cancel = undefined;
          one.due = true;
          resume();
        }, one.everyMs);
      }
      resume();
    };
    // Called from a promise, so that a read that throws is one that failed.
    new Promise<boolean | number>((done) => done(one.read())).then(ended, () => ended(false));
  }

  /** Starts the reads that are due, if reading is allowed now. */
  function resume(): void {
    publish();
    if (paused() !== undefined) return;
    for (const one of registrations) if (one.due) start(one);
  }

  return {
    input(): void {
      inputAt = { wall: now(), monotonic: monotonic() };
      watchIdle();
      resume();
    },

    /** The page has been hidden or shown. */
    visibility(): void {
      watchIdle();
      resume();
    },

    /** Reads now and then every `everyMs` after a read ends, until stopped. */
    register(read: ReadOnce, everyMs: number): () => void {
      const one: Registration = {
        read,
        everyMs,
        readAt: undefined,
        cancel: undefined,
        reading: false,
        due: true,
        again: false,
        owed: false,
        stopped: false,
      };
      registrations.add(one);
      watchIdle();
      resume();
      return () => {
        one.stopped = true;
        one.cancel?.();
        registrations.delete(one);
        if (registrations.size === 0) {
          cancelIdle?.();
          cancelIdle = undefined;
        }
        publish();
      };
    },

    /**
     * What this read shows has changed: it is made now if reading by itself is allowed, else once it
     * is. Nothing where it is not registered.
     */
    due(read: ReadOnce): void {
      for (const one of registrations) {
        if (one.read !== read) continue;
        if (one.reading) {
          one.owed = true;
          continue;
        }
        one.cancel?.();
        one.cancel = undefined;
        one.due = true;
      }
      resume();
    },

    /** Reads everything now, whether or not it would be read by itself. */
    refresh(): void {
      for (const one of registrations) {
        if (one.reading) one.again = true;
        else start(one);
      }
      publish();
    },

    subscribe(listener: () => void): () => void {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },

    get: (): Fresh => current,
  };
}
