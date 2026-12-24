import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { clear, get, MAX_BYTES, MAX_ENTRIES, remove, save, subscribe } from '../src/state/saved.ts';

const MIB = 1_048_576;
let kept: Map<string, string>;
let events: EventTarget;
let cookies: string[];

/** A store as the browser's, over a map; a test replaces a method to make it fail. */
const store = () => ({
  getItem: (key: string) => kept.get(key) ?? null,
  setItem: (key: string, value: string) => void kept.set(key, value),
  removeItem: (key: string) => void kept.delete(key),
});
let storage: ReturnType<typeof store>;

const refused = () => {
  throw new Error('refused');
};
const stored = (queries: unknown) => JSON.stringify({ v: 1, queries });
/** A query whose name is empty unless given, so that only its statement counts. */
const q = (statement: string, name = '') => ({ name, statement });
/** As another tab, or anything else on this origin, would leave it. */
const put = (text: string) => kept.set('saved', text);
const storageEvent = (key: string | null) =>
  events.dispatchEvent(Object.assign(new Event('storage'), { key }));

beforeEach(() => {
  kept = new Map();
  events = new EventTarget();
  cookies = [];
  storage = store();
  vi.stubGlobal('localStorage', storage);
  vi.stubGlobal('addEventListener', events.addEventListener.bind(events));
  vi.stubGlobal('removeEventListener', events.removeEventListener.bind(events));
  vi.stubGlobal('document', {
    set cookie(value: string) {
      cookies.push(value);
    },
  });
});
afterEach(() => {
  vi.unstubAllGlobals();
});

describe('saving a query', () => {
  it('keeps names and statements, in order, under one key and in no cookie', () => {
    expect(get()).toEqual({ queries: [] });
    expect(save('one', 'RETURN 1')).toBe('saved');
    expect(save('two', 'RETURN 2')).toBe('saved');
    const both = [q('RETURN 1', 'one'), q('RETURN 2', 'two')];
    expect(get()).toEqual({ queries: both });
    expect([...kept]).toEqual([['saved', stored(both)]]);
    expect(cookies).toEqual([]);
  });

  it('gives the same object until what is stored changes', () => {
    const empty = get();
    expect(get()).toBe(empty);
    save('one', 'RETURN 1');
    const first = get();
    expect(first).not.toBe(empty);
    expect(get()).toBe(first);
    save('two', 'RETURN 2');
    expect(get()).not.toBe(first);
  });

  it('keeps one of a name and statement saved twice, and both where either differs', () => {
    save('one', 'RETURN 1');
    expect(save('one', 'RETURN 1')).toBe('already');
    expect(save('again', 'RETURN 1')).toBe('saved');
    expect(save('one', 'RETURN 2')).toBe('saved');
    expect(get().queries).toHaveLength(3);
  });

  it('removes the entry of that name and statement, and only that one', () => {
    put(stored([q('A', 'x'), q('A', 'y'), q('B', 'x')]));
    expect(remove(q('A', 'x'))).toBe('removed');
    expect(get().queries).toEqual([q('A', 'y'), q('B', 'x')]);
    expect(remove(q('A', 'x'))).toBe('removed');
    expect(get().queries).toEqual([q('A', 'y'), q('B', 'x')]);
  });

  it('removes the first of two that are alike', () => {
    put(stored([q('A'), q('B'), q('A')]));
    expect(remove(q('A'))).toBe('removed');
    expect(get().queries).toEqual([q('B'), q('A')]);
  });
});

describe('the limits', () => {
  const many = (count: number) => Array.from({ length: count }, (_, i) => q(`RETURN ${i}`));

  it('are 200 entries and 1 MiB', () => {
    expect([MAX_ENTRIES, MAX_BYTES]).toEqual([200, MIB]);
  });

  it('take the 200th entry and refuse the 201st, keeping the 200', () => {
    put(stored(many(199)));
    expect(save('', 'the 200th')).toBe('saved');
    const before = kept.get('saved');
    expect(save('', 'the 201st')).toBe('too-many');
    expect(kept.get('saved')).toBe(before);
    expect(get().queries).toHaveLength(200);
  });

  it.each([
    ['one byte each', 'a'.repeat(MIB)],
    ['two bytes each', 'é'.repeat(MIB / 2)],
    ['four bytes each', '\u{1f600}'.repeat(MIB / 4)],
  ])('take 1 MiB of text and refuse one byte more, %s', (_, full) => {
    expect(save('', `${full}a`)).toBe('too-large');
    expect(kept.size).toBe(0);
    expect(save('', full)).toBe('saved');
    expect(get()).toEqual({ queries: [q(full)] });
    expect(save('', 'a')).toBe('too-large');
    expect(get().queries).toEqual([q(full)]);
  });

  it('count the names with the statements', () => {
    const statement = 'a'.repeat(MIB - 4);
    expect(save('ééa', statement)).toBe('too-large');
    expect(save('éé', statement)).toBe('saved');
    expect(get().queries).toHaveLength(1);
    expect(save('a', '')).toBe('too-large');
  });

  it('count the bytes of all the entries together', () => {
    expect(save('', 'é'.repeat(MIB / 2 - 1))).toBe('saved');
    expect(save('a', 'bc')).toBe('too-large');
    expect(save('a', 'b')).toBe('saved');
  });
});

describe('a damaged store', () => {
  it.each([
    ['not JSON', '{"v":1,"queries":['],
    ['empty', ''],
    ['null', 'null'],
    ['a list alone', '[{"name":"a","statement":"RETURN 1"}]'],
    ['another version', '{"v":2,"queries":[]}'],
    ['no list', '{"v":1}'],
    ['a list that is a string', stored('RETURN 1')],
    ['an entry that is a string', stored(['RETURN 1'])],
    ['an entry that is null', stored([q('A'), null])],
    ['an entry with no name', stored([{ statement: 'A' }])],
    ['a name that is not a string', stored([{ name: 1, statement: 'A' }])],
    ['an entry with no statement', stored([{ name: 'a' }])],
    ['a statement that is not a string', stored([{ name: 'a', statement: null }])],
    ['an entry with another member', stored([{ ...q('A'), at: 1 }])],
    ['another member', '{"v":1,"queries":[],"other":1}'],
    ['an entry too many', stored(Array.from({ length: 201 }, (_, i) => q(`${i}`)))],
    ['a byte too many', stored([q('a'.repeat(MIB), 'b')])],
  ])('is said and not written over: %s', (_, text) => {
    put(text);
    expect(get()).toEqual({ queries: [], trouble: 'damaged' });
    expect(get()).toBe(get());
    expect(save('nine', 'RETURN 9')).toBe('damaged');
    expect(remove(q('A'))).toBe('damaged');
    expect(kept.get('saved')).toBe(text);
  });

  it('goes only when cleared, and then takes a save', () => {
    put('not ours');
    expect(clear()).toBe(true);
    expect(kept.size).toBe(0);
    expect(save('one', 'RETURN 1')).toBe('saved');
  });
});

describe('a store the browser refuses', () => {
  it('is said to be blocked where the page may not reach it', () => {
    Object.defineProperty(globalThis, 'localStorage', { configurable: true, get: refused });
    expect(get()).toEqual({ queries: [], trouble: 'blocked' });
    expect(get()).toBe(get());
    expect(save('one', 'RETURN 1')).toBe('blocked');
    expect(remove(q('RETURN 1', 'one'))).toBe('blocked');
    expect(clear()).toBe(false);
  });

  it('is not written where it cannot be read', () => {
    put(stored([q('RETURN 1')]));
    storage.getItem = refused;
    expect(save('', 'RETURN 2')).toBe('blocked');
    expect(remove(q('RETURN 1'))).toBe('blocked');
    expect(kept.get('saved')).toBe(stored([q('RETURN 1')]));
  });

  it('keeps what it holds where a removal of the key fails, and tells no one', () => {
    put(stored([q('RETURN 1')]));
    const heard = vi.fn();
    const stop = subscribe(heard);
    storage.removeItem = refused;
    expect(clear()).toBe(false);
    expect(kept.get('saved')).toBe(stored([q('RETURN 1')]));
    expect(heard).not.toHaveBeenCalled();
    stop();
  });

  it('keeps what it holds, and says so, where a write fails', () => {
    save('', 'RETURN 1');
    save('', 'RETURN 2');
    const heard = vi.fn();
    const stop = subscribe(heard);
    storage.setItem = refused;
    expect(save('', 'RETURN 3')).toBe('not-written');
    expect(remove(q('RETURN 1'))).toBe('not-written');
    expect(get().queries).toEqual([q('RETURN 1'), q('RETURN 2')]);
    expect(heard).not.toHaveBeenCalled();
    stop();
  });
});

describe('two tabs', () => {
  it('keep each other’s writes', () => {
    save('', 'mine');
    get();
    put(stored([q('mine'), q('theirs')]));
    expect(save('', 'mine, later')).toBe('saved');
    expect(get().queries).toEqual([q('mine'), q('theirs'), q('mine, later')]);
    put(stored([q('mine'), q('theirs'), q('mine, later'), q('theirs, later')]));
    expect(remove(q('mine'))).toBe('removed');
    expect(get().queries).toEqual([q('theirs'), q('mine, later'), q('theirs, later')]);
  });

  it('are told of a change here and in the other tab, until they stop listening', () => {
    const heard = vi.fn();
    const stop = subscribe(heard);
    save('', 'RETURN 1');
    remove(q('RETURN 1'));
    clear();
    expect(heard).toHaveBeenCalledTimes(3);
    storageEvent('saved');
    storageEvent(null);
    expect(heard).toHaveBeenCalledTimes(5);
    storageEvent('another');
    expect(heard).toHaveBeenCalledTimes(5);
    stop();
    storageEvent('saved');
    save('', 'RETURN 2');
    expect(heard).toHaveBeenCalledTimes(5);
  });
});
