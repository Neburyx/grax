import { describe, expect, it, vi } from 'vitest';
import { newQueryHandle } from '../src/index.ts';

describe('new query handle', () => {
  it('encodes 16 bytes from the cryptographic generator', () => {
    const random = vi.spyOn(crypto, 'getRandomValues').mockImplementation((array) => {
      new Uint8Array((array as Uint8Array).buffer).fill(0xfb);
      return array;
    });
    expect(newQueryHandle()).toBe('-_v7-_v7-_v7-_v7-_v7-w');
    expect(random).toHaveBeenCalledOnce();
    expect(random.mock.calls[0]?.[0]).toHaveLength(16);
    random.mockRestore();
  });

  it('is different each time and canonical', () => {
    const handles = new Set(Array.from({ length: 100 }, newQueryHandle));
    expect(handles.size).toBe(100);
    for (const handle of handles) expect(handle).toMatch(/^[A-Za-z0-9_-]{21}[AQgw]$/);
  });
});
