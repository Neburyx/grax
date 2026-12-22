import { describe, expect, it } from 'vitest';
import { encodeQueryHandle } from '../src/index.ts';

describe('query handle', () => {
  it('encodes 16 bytes as unpadded base64url', () => {
    const counting = new Uint8Array(16).map((_, index) => index * 17);
    expect(encodeQueryHandle(counting)).toBe('ABEiM0RVZneImaq7zN3u_w');
    expect(encodeQueryHandle(new Uint8Array(16).fill(0xfb))).toBe('-_v7-_v7-_v7-_v7-_v7-w');
  });

  it('refuses any other length', () => {
    expect(() => encodeQueryHandle(new Uint8Array(15))).toThrow(RangeError);
    expect(() => encodeQueryHandle(new Uint8Array(17))).toThrow(RangeError);
  });
});
