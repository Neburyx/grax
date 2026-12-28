import { describe, expect, it, onTestFinished, vi } from 'vitest';
import { createRefresh, IDLE_MS } from '../src/state/refresh.ts';

/** A clock that moves only when the case says, with the timers set on it. */
function clock(start = 1_000_000) {
  let wall = start;
  let monotonic = 500;
  let shown = true;
  const timers = new Set<{ at: number; run: () => void }>();
  /** Lets the answers already given be taken. */
  const settle = async () => {
    for (let turn = 0; turn < 10; turn += 1) await Promise.resolve();
  };
  return {
    now: () => wall,
    monotonic: () => monotonic,
    visible: () => shown,
    later: (run: () => void, ms: number) => {
      const timer = { at: monotonic + ms, run };
      timers.add(timer);
      return () => void timers.delete(timer);
    },
    settle,
    pending: () => timers.size,
    show: (value: boolean) => {
      shown = value;
    },
    /** Wall time alone, as when the machine sleeps or its clock is set. */
    jump: (ms: number) => {
      wall += ms;
    },
    /** Passes this long on both clocks, running each timer when its time comes. */
    async pass(ms: number) {
      const end = monotonic + ms;
      await settle();
      for (;;) {
        const next = [...timers].sort((one, other) => one.at - other.at)[0];
        if (!next || next.at > end) break;
        wall += next.at - monotonic;
        monotonic = next.at;
        timers.delete(next);
        next.run();
        await settle();
      }
      wall += end - monotonic;
      monotonic = end;
    },
  };
}

function setup() {
  const time = clock();
  const refresh = createRefresh(time);
  return { time, refresh };
}

const reader = () => vi.fn(() => Promise.resolve(true));

/** A read that ends only when the case says. */
function slow() {
  const open: ((read: boolean) => void)[] = [];
  const read = vi.fn(() => new Promise<boolean>((done) => open.push(done)));
  return { read, end: (at: number, value = true) => open[at]?.(value) };
}

describe('reading by itself', () => {
  it('reads at once and then every interval', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 1_000);
    await time.settle();
    expect(read).toHaveBeenCalledTimes(1);
    await time.pass(999);
    expect(read).toHaveBeenCalledTimes(1);
    await time.pass(1);
    expect(read).toHaveBeenCalledTimes(2);
    await time.pass(3_000);
    expect(read).toHaveBeenCalledTimes(5);
  });

  it('never has two reads of one registration at once, and times the next from the end', async () => {
    const { time, refresh } = setup();
    const { read, end } = slow();
    refresh.register(read, 1_000);
    await time.pass(10_000);
    refresh.input();
    refresh.visibility();
    await time.settle();
    expect(read).toHaveBeenCalledTimes(1);
    end(0);
    await time.pass(999);
    expect(read).toHaveBeenCalledTimes(1);
    await time.pass(1);
    expect(read).toHaveBeenCalledTimes(2);
  });

  it('gives each registration its own interval', async () => {
    const { time, refresh } = setup();
    const often = reader();
    const seldom = reader();
    refresh.register(often, 1_000);
    refresh.register(seldom, 5_000);
    await time.pass(10_000);
    expect(often).toHaveBeenCalledTimes(11);
    expect(seldom).toHaveBeenCalledTimes(3);
  });
});

describe('a hidden page', () => {
  it('is not read, and is read when shown again', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 1_000);
    await time.settle();
    time.show(false);
    refresh.visibility();
    expect(refresh.get().paused).toBe('hidden');
    await time.pass(10_000);
    refresh.input();
    await time.settle();
    expect(read).toHaveBeenCalledTimes(1);
    time.show(true);
    refresh.visibility();
    await time.settle();
    expect(read).toHaveBeenCalledTimes(2);
    expect(refresh.get().paused).toBeUndefined();
  });

  it('is not read when registered, and is not when nothing has said it was hidden', async () => {
    const { time, refresh } = setup();
    const first = reader();
    const second = reader();
    refresh.register(first, 1_000);
    await time.settle();
    time.show(false);
    refresh.register(second, 1_000);
    await time.pass(5_000);
    expect(first).toHaveBeenCalledTimes(1);
    expect(second).not.toHaveBeenCalled();
    expect(refresh.get().paused).toBe('hidden');
  });

  it('keeps its interval when shown before the next read is due', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 1_000);
    await time.pass(100);
    time.show(false);
    refresh.visibility();
    await time.pass(100);
    time.show(true);
    refresh.visibility();
    await time.settle();
    expect(read).toHaveBeenCalledTimes(1);
    await time.pass(800);
    expect(read).toHaveBeenCalledTimes(2);
  });

  it('is read once by each registration that fell due, when shown again', async () => {
    const { time, refresh } = setup();
    const often = reader();
    const seldom = reader();
    refresh.register(often, 1_000);
    refresh.register(seldom, 3_000);
    await time.settle();
    time.show(false);
    refresh.visibility();
    await time.pass(10_000);
    time.show(true);
    refresh.visibility();
    await time.settle();
    expect(often).toHaveBeenCalledTimes(2);
    expect(seldom).toHaveBeenCalledTimes(2);
  });
});

describe('an idle page', () => {
  it('is read 299,999 ms after the last input', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, IDLE_MS - 1);
    await time.pass(IDLE_MS - 1);
    expect(read).toHaveBeenCalledTimes(2);
    expect(refresh.get().paused).toBeUndefined();
  });

  it('is not read 300,000 ms after the last input', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 100_000);
    await time.pass(IDLE_MS);
    expect(read).toHaveBeenCalledTimes(3);
    expect(refresh.get().paused).toBe('idle');
    await time.pass(IDLE_MS);
    expect(read).toHaveBeenCalledTimes(3);
  });

  it('says so at that moment, with no read due there', async () => {
    const { time, refresh } = setup();
    refresh.register(reader(), 10 * IDLE_MS);
    const heard = vi.fn();
    await time.settle();
    refresh.subscribe(heard);
    await time.pass(1_000);
    refresh.input();
    await time.pass(IDLE_MS - 1);
    expect(refresh.get().paused).toBeUndefined();
    expect(heard).not.toHaveBeenCalled();
    await time.pass(1);
    expect(refresh.get().paused).toBe('idle');
    expect(heard).toHaveBeenCalledTimes(1);
  });

  it('says so again after an input, when the interval is longer than the limit', async () => {
    const { time, refresh } = setup();
    refresh.register(reader(), 10 * IDLE_MS);
    await time.pass(IDLE_MS);
    refresh.input();
    expect(refresh.get().paused).toBeUndefined();
    await time.pass(IDLE_MS);
    expect(refresh.get().paused).toBe('idle');
  });

  it('is called hidden while it is both hidden and idle', async () => {
    const { time, refresh } = setup();
    refresh.register(reader(), 1_000);
    time.show(false);
    refresh.visibility();
    await time.pass(IDLE_MS);
    refresh.visibility();
    expect(refresh.get().paused).toBe('hidden');
  });

  it('counts from the last input', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 100_000);
    await time.pass(250_000);
    refresh.input();
    await time.pass(299_999);
    expect(read).toHaveBeenCalledTimes(6);
    expect(refresh.get().paused).toBeUndefined();
  });

  it('is read again at the next input, and becomes idle again after it', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 100_000);
    await time.pass(2 * IDLE_MS);
    refresh.input();
    await time.settle();
    expect(read).toHaveBeenCalledTimes(4);
    expect(refresh.get().paused).toBeUndefined();
    await time.pass(IDLE_MS);
    expect(read).toHaveBeenCalledTimes(6);
    expect(refresh.get().paused).toBe('idle');
  });

  it('is not made active by being shown', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 1_000);
    time.show(false);
    refresh.visibility();
    await time.pass(IDLE_MS);
    const before = read.mock.calls.length;
    time.show(true);
    refresh.visibility();
    await time.pass(5_000);
    expect(read).toHaveBeenCalledTimes(before);
    expect(refresh.get().paused).toBe('idle');
  });

  it('counts a sleep, which only wall time shows', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 1_000);
    await time.settle();
    time.jump(IDLE_MS);
    await time.pass(1_000);
    expect(read).toHaveBeenCalledTimes(1);
    expect(refresh.get().paused).toBe('idle');
  });

  it('counts monotonic time when the wall clock is set back', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 100_000);
    await time.settle();
    time.jump(-IDLE_MS);
    await time.pass(IDLE_MS);
    expect(read).toHaveBeenCalledTimes(3);
    expect(refresh.get().paused).toBe('idle');
  });
});

describe('a read asked for', () => {
  it('is made while hidden and while idle, and starts nothing by itself', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 1_000);
    await time.settle();
    time.show(false);
    refresh.refresh();
    await time.settle();
    expect(read).toHaveBeenCalledTimes(2);
    time.show(true);
    time.jump(IDLE_MS);
    refresh.refresh();
    await time.pass(10_000);
    expect(read).toHaveBeenCalledTimes(3);
    expect(refresh.get().paused).toBe('idle');
  });

  it('starts the interval anew', async () => {
    const { time, refresh } = setup();
    const read = reader();
    refresh.register(read, 1_000);
    await time.pass(600);
    refresh.refresh();
    await time.pass(999);
    expect(read).toHaveBeenCalledTimes(2);
    await time.pass(1);
    expect(read).toHaveBeenCalledTimes(3);
  });

  it('during a read is made once, after it', async () => {
    const { time, refresh } = setup();
    const { read, end } = slow();
    refresh.register(read, 1_000);
    await time.settle();
    refresh.refresh();
    refresh.refresh();
    await time.settle();
    expect(read).toHaveBeenCalledTimes(1);
    end(0);
    await time.settle();
    expect(read).toHaveBeenCalledTimes(2);
    end(1);
    await time.settle();
    expect(read).toHaveBeenCalledTimes(2);
  });
});

describe('what it says', () => {
  it('is when a read last succeeded, in wall time', async () => {
    const { time, refresh } = setup();
    let succeeds = true;
    refresh.register(() => Promise.resolve(succeeds), 1_000);
    expect(refresh.get()).toEqual({});
    await time.settle();
    expect(refresh.get()).toEqual({ readAt: 1_000_000 });
    succeeds = false;
    await time.pass(1_000);
    expect(refresh.get()).toEqual({ readAt: 1_000_000 });
    succeeds = true;
    await time.pass(1_000);
    expect(refresh.get()).toEqual({ readAt: 1_002_000 });
  });

  it('is the oldest of the last successes, leaving out one that never succeeded', async () => {
    const { time, refresh } = setup();
    let succeeds = true;
    refresh.register(() => Promise.resolve(false), 1_000);
    const stop = refresh.register(() => Promise.resolve(succeeds), 1_000);
    refresh.register(reader(), 1_000);
    await time.pass(1_000);
    expect(refresh.get().readAt).toBe(1_001_000);
    succeeds = false;
    await time.pass(5_000);
    expect(refresh.get().readAt).toBe(1_001_000);
    const heard = vi.fn();
    refresh.subscribe(heard);
    stop();
    expect(refresh.get().readAt).toBe(1_006_000);
    expect(heard).toHaveBeenCalledTimes(1);
  });

  it('goes on after a read that rejects or throws', async () => {
    const { time, refresh } = setup();
    const read = vi
      .fn<() => Promise<boolean>>()
      .mockRejectedValueOnce(new Error('rejected'))
      .mockImplementationOnce(() => {
        throw new Error('thrown');
      })
      .mockResolvedValue(true);
    refresh.register(read, 1_000);
    await time.pass(1_000);
    expect(refresh.get().readAt).toBeUndefined();
    await time.pass(1_000);
    expect(read).toHaveBeenCalledTimes(3);
    expect(refresh.get().readAt).toBe(1_002_000);
  });

  it('is the same object until something changes, and tells those still listening', async () => {
    const { time, refresh } = setup();
    refresh.register(reader(), 10_000);
    await time.settle();
    const first = refresh.get();
    const heard = vi.fn();
    const stop = refresh.subscribe(heard);
    refresh.input();
    refresh.visibility();
    expect(refresh.get()).toBe(first);
    expect(heard).not.toHaveBeenCalled();
    stop();
    await time.pass(10_000);
    expect(refresh.get()).not.toBe(first);
    expect(heard).not.toHaveBeenCalled();
  });
});

describe('stopping', () => {
  it('leaves no timer, and nothing said about the page that is gone', async () => {
    const { time, refresh } = setup();
    const read = reader();
    const other = reader();
    const stop = refresh.register(read, 1_000);
    const stopOther = refresh.register(other, 1_000);
    await time.settle();
    stop();
    await time.pass(1_000);
    expect(read).toHaveBeenCalledTimes(1);
    expect(other).toHaveBeenCalledTimes(2);
    stopOther();
    expect(time.pending()).toBe(0);
    expect(refresh.get()).toEqual({});
    refresh.input();
    refresh.visibility();
    refresh.refresh();
    await time.pass(10_000);
    expect(time.pending()).toBe(0);
    expect(other).toHaveBeenCalledTimes(2);
  });

  it('during a read sets no timer and takes nothing from the answer', async () => {
    const { time, refresh } = setup();
    const { read, end } = slow();
    const stop = refresh.register(read, 1_000);
    await time.settle();
    refresh.refresh();
    stop();
    end(0);
    await time.settle();
    expect(read).toHaveBeenCalledTimes(1);
    expect(time.pending()).toBe(0);
    expect(refresh.get()).toEqual({});
  });
});

describe('what the admin pages tell the clock', () => {
  /** The page's own clock, on a window and a document that only the case moves. */
  async function watched() {
    vi.useFakeTimers();
    // Run last: the clock still looks at the document while the registration is ended.
    onTestFinished(() => {
      vi.useRealTimers();
      vi.unstubAllGlobals();
    });
    vi.resetModules();
    const window = new EventTarget();
    const document = Object.assign(new EventTarget(), { visibilityState: 'visible' });
    vi.stubGlobal('window', window);
    vi.stubGlobal('document', document);
    const admin = await import('../src/state/admin.ts');
    const console = { stale: false, readOnly: false };
    const outdate = vi.fn(() => {
      console.stale = true;
    });
    admin.watch({ get: () => console as never, subscribe: () => () => {}, outdate });
    const read = reader();
    onTestFinished(admin.clock.register(read, admin.EVERY_MS));
    return { admin, window, document, console, read };
  }

  it.each(['pointerdown', 'pointermove', 'keydown', 'wheel'])(
    'takes %s for input, which ends the idle pause',
    async (kind) => {
      const { admin, window, read } = await watched();
      await vi.advanceTimersByTimeAsync(IDLE_MS);
      expect(admin.clock.get().paused).toBe('idle');
      const before = read.mock.calls.length;
      window.dispatchEvent(new Event(kind));
      await vi.advanceTimersByTimeAsync(0);
      expect(read).toHaveBeenCalledTimes(before + 1);
    },
  );

  it.each(['visibilitychange', 'focus', 'pageshow'])(
    'looks again on %s whether the page is hidden',
    async (kind) => {
      const { admin, window, document, read } = await watched();
      const tell = () =>
        (kind === 'visibilitychange' ? document : window).dispatchEvent(new Event(kind));
      await vi.advanceTimersByTimeAsync(0);
      document.visibilityState = 'hidden';
      tell();
      expect(admin.clock.get().paused).toBe('hidden');
      await vi.advanceTimersByTimeAsync(3 * admin.EVERY_MS);
      expect(read).toHaveBeenCalledTimes(1);
      document.visibilityState = 'visible';
      tell();
      await vi.advanceTimersByTimeAsync(0);
      expect(read).toHaveBeenCalledTimes(2);
    },
  );

  it('answers for the console as it is at that moment', async () => {
    const { admin, console } = await watched();
    expect([admin.isStale(), admin.isReadOnly()]).toEqual([false, false]);
    console.readOnly = true;
    admin.outdate();
    expect([admin.isStale(), admin.isReadOnly()]).toEqual([true, true]);
  });
});
