/** How labels and types are to look: what is stored, what is read back, and what comes of it. */
import type { Cell } from '@grax/wire';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
// Loaded before anything is stubbed: the editor's library looks at the document as it loads.
import '../src/format/text.ts';

let kept: Map<string, string>;
let events: EventTarget;
const refused = () => {
  throw new Error('refused');
};
const store = () => ({
  getItem: (key: string) => kept.get(key) ?? null,
  setItem: (key: string, value: string) => void kept.set(key, value),
  removeItem: (key: string) => void kept.delete(key),
  clear: () => kept.clear(),
});
let storage: ReturnType<typeof store>;

beforeEach(() => {
  // The table of colours and the choices are the page's own: each case has a page of its own.
  vi.resetModules();
  kept = new Map();
  events = new EventTarget();
  storage = store();
  vi.stubGlobal('localStorage', storage);
  vi.stubGlobal('sessionStorage', { clear: () => {} });
  vi.stubGlobal('addEventListener', events.addEventListener.bind(events));
  vi.stubGlobal('removeEventListener', events.removeEventListener.bind(events));
  vi.stubGlobal('document', { documentElement: { dataset: {} } });
});
afterEach(() => {
  vi.unstubAllGlobals();
});

const load = () => import('../src/state/label-colours.ts');
const put = (value: unknown) =>
  kept.set('styles', typeof value === 'string' ? value : JSON.stringify(value));
const sound = { v: 1, label: [['Person', { colour: '#112233' }]], type: [] };

describe('the colour of a label', () => {
  it('is given in order of first meeting, is kept, and repeats after six', async () => {
    const { labelSlot, feedLabels } = await load();
    expect(labelSlot(undefined)).toBe(0);
    expect(labelSlot('z')).toBe(1);
    feedLabels(['a', 'z', 'b']);
    expect(['z', 'a', 'b', 'c', 'd', 'e', 'f'].map(labelSlot)).toEqual([1, 3, 2, 4, 5, 6, 1]);
  });
});

describe('what is chosen for a label or a type', () => {
  it('is kept under one key, by name, and merged choice by choice', async () => {
    const { choose, styles } = await load();
    choose('label', 'Person', { colour: '#112233' });
    choose('label', 'Person', { step: 5, text: 'p:name' });
    choose('type', 'KNOWS', { text: 'p:since' });
    expect([...kept.keys()]).toEqual(['styles']);
    expect(JSON.parse(kept.get('styles') as string)).toEqual({
      v: 1,
      label: [['Person', { colour: '#112233', step: 5, text: 'p:name' }]],
      type: [['KNOWS', { text: 'p:since' }]],
    });
    const before = styles();
    expect(styles()).toBe(before);
    // One choice given up leaves the others; all given up leaves no entry.
    choose('label', 'Person', { colour: undefined } as never);
    expect(styles().label.get('Person')).toEqual({ step: 5, text: 'p:name' });
    choose('label', 'Person', undefined);
    expect(styles().label.size).toBe(0);
    expect(styles().type.size).toBe(1);
  });

  it.each([
    ['no JSON', '{"v":1,'],
    ['null', 'null'],
    ['another version', { ...sound, v: 2 }],
    ['longer than is read', JSON.stringify({ ...sound, pad: 'x'.repeat(100_000) })],
  ])('is nothing where what is stored is %s', async (_, value) => {
    const { styles } = await load();
    put(value);
    expect([styles().label.size, styles().type.size]).toEqual([0, 0]);
  });

  it('takes of what is stored only what is sound', async () => {
    const { styles } = await load();
    put({
      v: 1,
      label: [
        ['a', { colour: 'red', step: 6, text: 'url(x)', more: 'no' }],
        ['b', { colour: '#AbCdEf', step: 1, text: 'id' }],
        ['c', { step: 1.5, text: `p:${'k'.repeat(1_000)}` }],
        ['d', null],
        ['n'.repeat(1_001), { step: 2 }],
        [7, { step: 2 }],
        'e',
      ],
      type: { KNOWS: { step: 2 } },
    });
    expect([...styles().label]).toEqual([
      ['a', {}],
      ['b', { colour: '#AbCdEf', step: 1, text: 'id' }],
      ['c', {}],
      ['d', {}],
    ]);
    expect(styles().type.size).toBe(0);
  });

  it('holds 200 names of a kind, and gives up the oldest first', async () => {
    const { choose, styles } = await load();
    for (let at = 0; at <= 200; at++) choose('label', `L${at}`, { step: 2 });
    expect(styles().label.size).toBe(200);
    expect([styles().label.has('L0'), styles().label.has('L200')]).toEqual([false, true]);
    // A name that is too long holds until the reload, and is not stored.
    choose('label', 'x'.repeat(1_001), { step: 2 });
    expect(styles().label.has('x'.repeat(1_001))).toBe(true);
    expect(kept.get('styles')).not.toContain('x'.repeat(1_001));
  });

  it('never stores more than it would read again', async () => {
    const { choose, styles } = await load();
    const name = (at: number) => `${at}`.padEnd(1_000, 'n');
    for (let at = 0; at < 120; at++) choose('label', name(at), { step: 2 });
    expect((kept.get('styles') as string).length).toBeLessThanOrEqual(100_000);
    // The page still has the last choice, though the browser does not.
    expect(styles().label.has(name(119))).toBe(true);
  });

  it('follows another tab, and tells of it', async () => {
    const { styles, subscribeStyles } = await load();
    const told = vi.fn();
    const stop = subscribeStyles(told);
    const event = (key: string | null) =>
      events.dispatchEvent(Object.assign(new Event('storage'), { key }));
    expect(styles().label.size).toBe(0);
    put(sound);
    event('saved');
    expect(told).not.toHaveBeenCalled();
    event('styles');
    expect(styles().label.get('Person')).toEqual({ colour: '#112233' });
    kept.clear();
    event(null);
    expect(styles().label.size).toBe(0);
    expect(told).toHaveBeenCalledTimes(2);
    stop();
    event('styles');
    expect(told).toHaveBeenCalledTimes(2);
  });

  it('lasts in the page where the browser will not store it', async () => {
    const { choose, styles } = await load();
    storage.setItem = refused;
    choose('type', 'KNOWS', { step: 3 });
    expect(styles().type.get('KNOWS')).toEqual({ step: 3 });
    storage.getItem = refused;
    expect(styles().type.get('KNOWS')).toEqual({ step: 3 });
  });

  it('goes with Clear local data, and says where it could not', async () => {
    const { choose, styles, clearStyles } = await load();
    const { clearLocalData } = await import('../src/views/clear-data.tsx');
    choose('label', 'Person', { step: 2 });
    expect(clearLocalData()).toBe('Local data cleared.');
    expect([kept.size, styles().label.size]).toEqual([0, 0]);
    choose('label', 'Person', { step: 2 });
    storage.removeItem = refused;
    expect(clearStyles()).toBe(false);
  });
});

describe('what the choices come to in a drawing', () => {
  const node = (id: string, labels: string[], props: [string, Cell][]): Cell => ({
    type: 'node',
    db: 'd',
    id,
    labels,
    props: new Map(props),
  });
  const rows: Cell[][] = [
    [node('1', ['P'], [['city', 'Oslo']])],
    [node('2', ['P'], [['city', '  ']])],
    [node('3', ['P'], [])],
    [node('4', ['Q', 'P'], [['city', 'Bergen']])],
    [
      {
        type: 'edge',
        db: 'd',
        id: '9',
        relationshipType: 'KNOWS',
        src: '1',
        dst: '2',
        props: new Map(),
      },
    ],
  ];

  it('puts the property in the node, and "id N" where it is missing or blank', async () => {
    const { graphOf, styledBy } = await import('../src/views/graph-view.tsx');
    const chosen = {
      label: new Map([['P', { text: 'p:city' }]]),
      type: new Map([['KNOWS', { text: 'p:since', step: 4 }]]),
    };
    const { nodes, edges } = styledBy(graphOf({ columns: ['n'], rows }, rows.length), chosen);
    // By the first label alone: the fourth is a `Q`.
    expect([...nodes].map(([id, { text, quiet }]) => [id, text, quiet])).toEqual([
      ['1', 'Oslo', false],
      ['2', 'id 2', true],
      ['3', 'id 3', true],
    ]);
    // A line without the property keeps its type: no text of its own.
    expect(edges.get('9')).toEqual({ width: 4 });
  });
});
