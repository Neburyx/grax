import { afterEach, describe, expect, it } from 'vitest';
import { join, resume, type Seat } from '../src/views/graph-live.ts';

const seats: Seat[] = [];
afterEach(() => {
  for (const seat of seats.splice(0)) seat.leave();
});

/** A view that counts how often it is drawn. */
function view() {
  const seen = { starts: 0, state: 'off' };
  const seat = join(
    () => {
      seen.starts++;
      return () => {};
    },
    (state) => {
      seen.state = state;
    },
  );
  seats.push(seat);
  return { seat, seen };
}
type View = ReturnType<typeof view>;
const states = (...views: View[]) => views.map(({ seen }) => seen.state);
/** Mounted out of sight, then scrolled to. */
function scrolled({ seat }: View) {
  seat.seen(false);
  seat.seen(true);
}
const four = () => [view(), view(), view(), view()] as [View, View, View, View];

describe('the seats of the drawings', () => {
  it('are taken from the one drawn longest ago, by a press and by a view put in sight', () => {
    const [a, b, c, d] = four();
    for (const { seat } of [a, b, c, d]) seat.seen(true);
    expect(states(a, b, c, d)).toEqual(['waiting', 'live', 'live', 'live']);
    a.seat.press();
    expect(states(a, b, c, d)).toEqual(['live', 'waiting', 'live', 'live']);
  });

  it('go, when free, to the one that has waited longest; a view scrolled to waits', () => {
    const [a, b, c, d] = four();
    const e = view();
    for (const each of [a, b, c, d, e]) scrolled(each);
    expect(states(a, b, c, d, e)).toEqual(['live', 'live', 'live', 'waiting', 'waiting']);
    b.seat.seen(false);
    expect(states(d, e)).toEqual(['live', 'waiting']);
  });

  it('come back to a stopped preparation when it is scrolled to again, once', () => {
    const a = view();
    a.seat.seen(true);
    a.seat.stopped();
    a.seat.seen(true);
    expect([a.seen.state, a.seen.starts]).toEqual(['stopped', 1]);
    a.seat.seen(false);
    a.seat.seen(true);
    resume();
    expect([a.seen.state, a.seen.starts]).toEqual(['live', 2]);
  });

  it('go first to what a run stopped, when the run has ended', () => {
    const [a, b, c, d] = four();
    for (const each of [a, b, c, d]) scrolled(each);
    a.seat.stopped();
    expect(states(a, d)).toEqual(['stopped', 'waiting']);
    resume();
    expect(states(a, b, c, d)).toEqual(['live', 'live', 'live', 'waiting']);
    expect(a.seen.starts).toBe(2);
  });
});
