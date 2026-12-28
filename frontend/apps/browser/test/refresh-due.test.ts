import { describe, expect, it, vi } from 'vitest';
import { createRefresh } from '../src/state/refresh.ts';
import { settle } from './admin-server.ts';

function setup() {
  let shown = true;
  const refresh = createRefresh({
    now: () => 1_000,
    monotonic: () => 0,
    visible: () => shown,
    later: () => () => {},
  });
  return {
    refresh,
    show(value: boolean) {
      shown = value;
      refresh.visibility();
    },
  };
}

const reader = () => vi.fn<() => Promise<boolean | number>>(() => Promise.resolve(true));

describe('a read made due', () => {
  it('waits while the page is hidden, and is made on return, alone', async () => {
    const { refresh, show } = setup();
    const due = reader();
    const other = reader();
    refresh.register(due, 10);
    refresh.register(other, 10);
    await settle();
    show(false);
    refresh.due(due);
    await settle();
    expect(due).toHaveBeenCalledTimes(1);
    show(true);
    await settle();
    expect(due).toHaveBeenCalledTimes(2);
    expect(other).toHaveBeenCalledTimes(1);
  });

  it('is nothing for a page that is not open', async () => {
    const { refresh } = setup();
    const read = reader();
    refresh.register(read, 10)();
    refresh.due(read);
    await settle();
    expect(read).toHaveBeenCalledTimes(1);
  });

  it('follows the read that is on its way', async () => {
    const { refresh } = setup();
    let end: (read: boolean) => void = () => {};
    const read = vi.fn(
      () =>
        new Promise<boolean>((done) => {
          end = done;
        }),
    );
    refresh.register(read, 10);
    refresh.due(read);
    expect(read).toHaveBeenCalledTimes(1);
    end(true);
    await settle();
    expect(read).toHaveBeenCalledTimes(2);
  });

  it('dates what is shown by the time the read gives', async () => {
    const { refresh } = setup();
    refresh.register(() => Promise.resolve(400), 10);
    await settle();
    expect(refresh.get().readAt).toBe(400);
  });
});
