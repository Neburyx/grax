import { afterEach, describe, expect, it } from 'vitest';
import { join, resume, type Seat } from '../src/views/graph-live.ts';

const seats: Seat[] = [];
afterEach(() => {
  for (const seat of seats.splice(0)) seat.leave();
});

describe('a drawing stopped by a new run', () => {
  it('is drawn once where it was pressed before the run ended', () => {
    let starts = 0;
    let ends = 0;
    const seat = join(
      () => {
        starts++;
        return () => ends++;
      },
      () => {},
    );
    seats.push(seat);
    seat.seen(true);
    seat.stopped();
    seat.press();
    resume();
    expect([starts, ends]).toEqual([2, 1]);
    seat.leave();
    expect([starts, ends]).toEqual([2, 2]);
  });
});
