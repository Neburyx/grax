import { describe, expect, it } from 'vitest';
import { inCircle } from '../src/label.ts';

/** Six pixels a character, whatever it is. */
const width = (text: string) => [...text].length * 6;

describe('a name in its circle', () => {
  it('stays on one line where it fits, and is not there where it says nothing', () => {
    expect(inCircle('  Ada ', width)).toEqual(['Ada']);
    expect([inCircle('', width), inCircle(' \n\t ', width)]).toEqual([[], []]);
  });

  it('breaks at a space, or after a sign that parts words', () => {
    expect(inCircle('Grace Hopper', width)).toEqual(['Grace', 'Hopper']);
    expect(inCircle('graph_store', width)).toEqual(['graph_', 'store']);
  });

  it('breaks a long word with a hyphen between letters, and digits without one', () => {
    const [first, second] = inCircle('abcdefghijklm', width);
    expect(first).toMatch(/^[a-z]+-$/);
    expect(`${first?.slice(0, -1)}${second}`).toBe('abcdefghijklm');
    const digits = inCircle('1234567890123', width);
    expect(digits.join('')).toBe('1234567890123');
    expect(digits.length).toBeGreaterThan(1);
  });

  it('cuts with … what three lines do not hold, and two in a small circle', () => {
    for (const [radius, most] of [
      [28, 3],
      [20, 2],
    ] as const) {
      const lines = inCircle('alpha beta gamma '.repeat(10), width, radius);
      expect(lines).toHaveLength(most);
      expect(lines.at(-1)).toMatch(/…$/);
      for (const line of lines) expect(width(line)).toBeLessThan(2 * radius);
    }
  });

  it('keeps a hostile name whole in its characters and bounded in its lines', () => {
    const lines = inCircle('🦀'.repeat(10_000), width);
    expect(lines).toHaveLength(3);
    // No half of a pair is left, at a break or before the cut.
    for (const line of lines) expect(line).not.toMatch(/\p{Cs}/u);
    // A circle too small for anything still ends, with a character a line at most.
    expect(inCircle('abc def ghi', () => 1_000, 4).length).toBeLessThanOrEqual(2);
  });
});
