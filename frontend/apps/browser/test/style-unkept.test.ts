import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { choose, clearStyles, STYLES_KEY, styles, unkept } from '../src/state/label-colours.ts';

let kept: Map<string, string>;
let full: boolean;

beforeEach(() => {
  kept = new Map();
  full = false;
  vi.stubGlobal('localStorage', {
    getItem: (key: string) => kept.get(key) ?? null,
    setItem: (key: string, value: string) => {
      if (full) throw Object.assign(new Error('full'), { name: 'QuotaExceededError' });
      kept.set(key, value);
    },
    removeItem: (key: string) => void kept.delete(key),
  });
});
afterEach(() => {
  clearStyles();
  vi.unstubAllGlobals();
});

const stored = () => kept.get(STYLES_KEY) ?? '';

describe('a choice that is not stored', () => {
  it('holds for a label too long to be stored, and says why', () => {
    const long = 'L'.repeat(1_001);
    choose('label', long, { step: 5 });
    expect(styles().label.get(long)).toEqual({ step: 5 });
    expect(unkept('label', long)).toBe('long');
    expect(stored()).not.toContain('LLL');
  });

  it('holds for a property too long to be stored, with the rest stored', () => {
    const text = `p:${'k'.repeat(1_001)}`;
    choose('type', 'R', { step: 2, text });
    expect(styles().type.get('R')).toEqual({ step: 2, text });
    expect(unkept('type', 'R')).toBe('long');
    expect(stored()).toContain('"step":2');
    expect(stored()).not.toContain('kkk');
  });

  it('holds where the store is full, and says so', () => {
    full = true;
    choose('label', 'Person', { step: 4 });
    expect(styles().label.get('Person')).toEqual({ step: 4 });
    expect(unkept('label', 'Person')).toBe('full');
  });

  it('is given up by going back to the standard', () => {
    full = true;
    choose('label', 'Person', { step: 4 });
    full = false;
    choose('label', 'Person', undefined);
    expect(styles().label.has('Person')).toBe(false);
    expect(unkept('label', 'Person')).toBeUndefined();
  });

  it('is nothing for a property name of the longest that is stored', () => {
    const text = `p:${'k'.repeat(998)}`;
    choose('label', 'Person', { text });
    expect(unkept('label', 'Person')).toBeUndefined();
    expect(stored()).toContain(text);
  });
});
