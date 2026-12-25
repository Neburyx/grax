import { describe, expect, it } from 'vitest';
import { REST, wheelGuard } from '../src/wheel.ts';

const turn = (timeStamp: number, deltaY = 100, more: object = {}) => ({
  timeStamp,
  deltaY,
  deltaMode: 0,
  ctrlKey: false,
  metaKey: false,
  ...more,
});

describe('a wheel over a drawing', () => {
  it('zooms in when turned up and out when turned down, evenly and by no more than a step', () => {
    const { over } = wheelGuard();
    expect(over(turn(0, -100))).toBeCloseTo(Math.exp(-0.4), 9);
    expect(over(turn(0, 100))).toBeCloseTo(Math.exp(0.4), 9);
    expect(over(turn(0, 5000))).toBe(over(turn(0, 100)));
    expect((over(turn(0, 4)) as number) ** 25).toBeCloseTo(over(turn(0, 100)) as number, 9);
    expect(over(turn(0, 3, { deltaMode: 1 }))).toBe(over(turn(0, 48)));
    expect(over(turn(0, 0))).toBeNull();
  });

  it('is the page’s while a scroll that began elsewhere has not rested', () => {
    const guard = wheelGuard();
    guard.scrolled(turn(1_000));
    expect(guard.over(turn(1_000 + REST - 1))).toBeNull();
    // Each event that scrolls the page keeps the scroll going.
    guard.scrolled(turn(1_000 + REST - 1));
    expect(guard.over(turn(1_000 + 2 * REST - 2))).toBeNull();
    expect(guard.over(turn(1_000 + 2 * REST - 1))).not.toBeNull();
  });

  it('zooms at once with Ctrl or ⌘, and after a wheel that only went sideways', () => {
    const guard = wheelGuard();
    guard.scrolled(turn(1_000, 0));
    expect(guard.over(turn(1_001))).not.toBeNull();
    guard.scrolled(turn(1_001));
    for (const held of [{ ctrlKey: true }, { metaKey: true }]) {
      expect(guard.over(turn(1_002, 100, held))).not.toBeNull();
    }
  });
});
