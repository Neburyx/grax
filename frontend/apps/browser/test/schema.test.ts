import { describe, expect, it } from 'vitest';
import { get, names } from '../src/state/schema.ts';

describe('schema', () => {
  it('is unread before it is asked for, and the same object until then', () => {
    expect(get()).toEqual({ state: 'unread' });
    expect(get()).toBe(get());
  });

  it('has no name to offer yet', () => {
    expect(names()).toEqual({ labels: [], relationshipTypes: [], propertyKeys: [] });
  });
});
