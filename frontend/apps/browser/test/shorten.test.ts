import { describe, expect, it } from 'vitest';
import { middle, shorten } from '../src/shorten.ts';

describe('a name cut in its middle', () => {
  it('leaves a name that fits as it is', () => {
    expect(shorten('Person', 6)).toBe('Person');
    // Two units each, one character each.
    expect(shorten('𝔸𝔹ℂ𝔻', 4)).toBe('𝔸𝔹ℂ𝔻');
  });

  it('keeps the start and the end, so that names alike at one end differ', () => {
    const long = 'A'.repeat(10_000);
    expect(shorten(`${long}X`, 9)).toBe('AAAA…AAAX');
    expect(shorten(`X${long}`, 8)).toBe('XAAA…AAA');
    expect(shorten('abcdef', 2)).toBe('a…');
  });

  it('counts characters and halves no pair', () => {
    for (const name of ['😀'.repeat(50), `a${'😀'.repeat(50)}b`]) {
      for (let most = 1; most < 12; most++) {
        const cut = middle(name, most);
        expect(Array.from(cut)).toHaveLength(most);
        expect(cut).not.toMatch(/\p{Surrogate}/u);
      }
    }
  });

  it('writes what cannot be seen as its escape, after the cut', () => {
    expect(shorten('a\u202eb', 9)).toBe('a\\u202Eb');
    expect(shorten(`\u0000${'x'.repeat(99)}\u2066`, 5)).toBe('\\u0000x…x\\u2066');
    // Drawn text gets the characters themselves, and marks their escapes itself.
    expect(middle('a\u202eb', 9)).toBe('a\u202eb');
  });
});
