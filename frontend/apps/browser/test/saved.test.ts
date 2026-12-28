import { createElement, isValidElement, type ReactNode } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
// Loaded before anything is stubbed: the editor's library looks at the document as it loads.
import '../src/format/text.ts';
import { get as history, watch } from '../src/state/history.ts';
import { clear, get, MAX_BYTES, MAX_ENTRIES, remove, save, subscribe } from '../src/state/saved.ts';
import { current } from '../src/state/theme.ts';
import { ClearData } from '../src/views/clear-data.tsx';
import { IconButton } from '../src/views/icon.tsx';
import { keep, opening, Save } from '../src/views/save.tsx';
import { listed, SavedPanel } from '../src/views/saved-panel.tsx';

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

// Whatever it comes to draw, what is read here is the panel's own.
vi.mock('../src/views/clear-data.tsx', () => ({ ClearData: () => null }));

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

/** Draws what it is given, and so gives the hooks of what is called there a place. */
const Probe = ({ draw }: { draw: () => ReactNode }) => draw();

type Press = {
  className?: string;
  onClick: (event: { detail: number }) => void;
  onMouseDown: (event: { detail: number; preventDefault: () => void }) => void;
  onKeyDown: (event: { key: string; repeat: boolean; preventDefault: () => void }) => void;
};

/** A component drawn to text, what its buttons do, and every kind of part it is made of. */
function draw(component: () => ReactNode) {
  let tree: ReactNode;
  const markup = renderToStaticMarkup(
    createElement(Probe, {
      draw: () => {
        tree = component();
        return tree;
      },
    }),
  );
  const buttons: Press[] = [];
  const parts: unknown[] = [];
  const walk = (node: ReactNode) => {
    if (Array.isArray(node)) node.forEach(walk);
    else if (isValidElement<Press & { children?: ReactNode }>(node)) {
      parts.push(node.type);
      if (node.type === 'button' || node.type === IconButton) buttons.push(node.props);
      walk(node.props.children);
    }
  };
  walk(tree);
  const text = markup.replace(/<[^>]*>/g, '');
  return { markup, text, buttons, parts };
}

/** Whether a held `Enter`, and one first pressed, are kept from the button. */
const stops = (button: Press, repeat: boolean) => {
  const preventDefault = vi.fn();
  button.onKeyDown({ key: 'Enter', repeat, preventDefault });
  return preventDefault.mock.calls.length > 0;
};

describe('the Save button', () => {
  it('is named for what it saves, and says nothing until pressed', () => {
    const { markup } = draw(() => Save({ text: () => '', edited: { current: undefined } }));
    expect(markup).toMatch(/<button[^>]*aria-label="Save statement"><svg.*?<\/svg>Save<\/button>/);
    expect(markup).toContain('<p class="save-said" role="status"></p>');
  });

  it('asks for no name where the editor is blank', () => {
    expect(opening('')).toEqual({ said: 'Write a statement first.' });
    expect(opening(' \n\t ')).toEqual({ said: 'Write a statement first.' });
    expect(opening('  RETURN 1\n')).toEqual({ statement: '  RETURN 1\n' });
  });

  it('keeps the statement as it is, under the name or as Untitled', () => {
    expect(keep('one', ' RETURN 1 ')).toEqual({ done: true, said: 'Saved.' });
    expect(keep('one', ' RETURN 1 ')).toEqual({
      done: true,
      said: 'Already saved under this name.',
    });
    expect(keep('  ', 'RETURN 2').done).toBe(true);
    expect(get().queries).toEqual([q(' RETURN 1 ', 'one'), q('RETURN 2', 'Untitled')]);
  });

  it.each([
    [
      'the list is full',
      () => put(stored(Array.from({ length: 200 }, (_, i) => q(`${i}`)))),
      'Not saved: at most 200 statements can be saved. Delete one first.',
    ],
    [
      'the text is too much',
      () => put(stored([q('a'.repeat(MIB - 4))])),
      'Not saved: saved statements hold at most 1 MiB of text.',
    ],
    [
      'what is stored is damaged',
      () => put('not ours'),
      'Not saved: what is stored cannot be read. “Clear local data”, in Saved, removes it.',
    ],
    [
      'storage is blocked',
      () => {
        storage.getItem = refused;
      },
      'Not saved: this browser does not let the page store anything.',
    ],
    [
      'the write fails',
      () => {
        storage.setItem = refused;
      },
      'Not saved: the browser did not take it. Its storage may be full.',
    ],
  ])('is not done with, and says why, where %s', (_, arrange, said) => {
    arrange();
    expect(keep('name', 'RETURN 1')).toEqual({ done: false, said });
  });
});

describe('the Saved drawer', () => {
  const NONE = 'Nothing saved yet. Write a statement and choose Save.';
  const DAMAGED_SAID =
    'What is stored here cannot be read as saved statements. It is left as it is.';
  const BLOCKED_SAID =
    'This browser does not let the page store anything: nothing can be saved or listed.';

  let inserted: ReturnType<typeof vi.fn<(text: string) => void>>;
  let placed: ReturnType<typeof vi.fn<(statement: string) => void>>;
  const panel = () => draw(() => SavedPanel({ put: placed, insert: inserted }));

  beforeEach(() => {
    placed = vi.fn();
    inserted = vi.fn();
  });

  it('says that there is nothing yet, how many fit, and offers to clear', () => {
    const { markup, text, parts } = panel();
    expect(text).toBe(
      `${NONE}0 of 200. Kept on this device, for this address and port, without parameter values.`,
    );
    expect(markup).toContain('<div role="status"></div>');
    expect(parts).toContain(ClearData);
  });

  it.each([
    ['damaged', () => put('not ours'), DAMAGED_SAID],
    [
      'blocked',
      () => {
        storage.getItem = refused;
      },
      BLOCKED_SAID,
    ],
  ])('says that the store is %s, not that it is empty, and offers to clear', (_, arrange, said) => {
    arrange();
    const { text, parts } = panel();
    expect(text).toBe(said);
    expect(parts).toContain(ClearData);
  });

  it('lists the newest first', () => {
    save('old', 'RETURN 1');
    save('new', 'RETURN 2');
    const { markup, text } = panel();
    expect(text).toContain(
      'new RETURN 2old RETURN 12 of 200. Kept on this device, for this address',
    );
    expect(text).not.toContain(NONE);
    expect(markup).toContain('<ul aria-label="Saved statements">');
  });

  it('keys an entry by what it is and which of the alike it is, not by its place', () => {
    const [a, b] = [q('A', 'x'), q('B', 'x')];
    const keys = (queries: (typeof a)[]) => listed(queries).map(({ key }) => key);
    const before = keys([a, b, a]);
    expect(new Set(before).size).toBe(3);
    // One more, and one gone: those that stay keep their keys.
    expect(keys([a, b, a, q('C')]).slice(1)).toEqual(before);
    expect(keys([a, a])).toEqual([before[0], before[2]]);
  });

  it('names each Delete by the name as drawn', () => {
    save('one', 'RETURN 1');
    const { markup } = panel();
    const [, act, name] = /id="([^"]+)" aria-labelledby="\1 ([^"]+)"/.exec(markup) ?? [];
    expect(act).toBeTruthy();
    expect(markup).toContain(`<span class="saved-title" id="${name}"><bdi>one</bdi></span>`);
  });

  it('draws a hostile name and statement as text, controls escaped and strings apart', () => {
    save('<img src=x>\u202e"', "RETURN '<b>\u202e'");
    const { markup } = panel();
    expect(markup).not.toContain('<img');
    expect(markup).not.toContain('<b>');
    expect(markup).not.toContain('\u202e');
    expect(markup).toContain(
      '<bdi>&lt;img src=x&gt;<span class="escaped">\\u202E</span>&quot;</bdi>',
    );
    expect(markup).toContain(
      '<bdi>&#x27;&lt;b&gt;<span class="escaped">\\u202E</span>&#x27;</bdi>',
    );
  });

  it('draws only the beginning of a long name and statement', () => {
    save(`${'n'.repeat(100)}end`, `${'s'.repeat(200)}cut`);
    const { text } = panel();
    expect(text).toContain(`${'n'.repeat(100)}… 3 more characters`);
    expect(text).toContain(`${'s'.repeat(200)}… 3 more characters`);
    expect(text).not.toContain('nend');
    expect(text).not.toContain('scut');
  });

  it('puts the whole statement in the editor once, and inserts nothing', () => {
    const long = `RETURN 1 //${'x'.repeat(300)}`;
    save('long', long);
    const [use] = panel().buttons;
    use?.onClick({ detail: 1 });
    use?.onClick({ detail: 2 });
    // By the keyboard.
    use?.onClick({ detail: 0 });
    expect(placed.mock.calls).toEqual([[long], [long]]);
    expect(inserted).not.toHaveBeenCalled();
    const preventDefault = vi.fn();
    use?.onMouseDown({ detail: 1, preventDefault });
    expect(preventDefault).not.toHaveBeenCalled();
    use?.onMouseDown({ detail: 2, preventDefault });
    expect(preventDefault).toHaveBeenCalledTimes(1);
  });

  it('deletes that entry once, and not again for a second click or a held key', () => {
    save('old', 'RETURN 1');
    save('new', 'RETURN 2');
    const oldest = panel().buttons[3] as Press;
    oldest.onClick({ detail: 2 });
    expect(get().queries).toHaveLength(2);
    expect(stops(oldest, true)).toBe(true);
    expect(stops(oldest, false)).toBe(false);
    oldest.onClick({ detail: 1 });
    expect(get().queries).toEqual([q('RETURN 2', 'new')]);
  });
});

describe('clearing local data', async () => {
  // The file replaces it for the drawer’s cases; these are its own.
  const real = await vi.importActual<typeof import('../src/views/clear-data.tsx')>(
    '../src/views/clear-data.tsx',
  );
  const CLEARED = 'Local data cleared.';
  const NOT_CLEARED =
    'History is cleared. The browser did not let the page clear all it has stored: delete the data of this site in the browser’s settings.';

  let tab: Map<string, string>;
  let dark: boolean;
  let page: { dataset: { theme?: string } };
  let local: ReturnType<typeof store> & { clear: () => void };
  let session: typeof local;
  let id = 0;

  const emptied = (map: () => Map<string, string>) => ({
    getItem: (key: string) => map().get(key) ?? null,
    setItem: (key: string, value: string) => void map().set(key, value),
    removeItem: (key: string) => void map().delete(key),
    clear: () => map().clear(),
  });
  /** A run of this page, listed in its history. */
  const ran = () => {
    const entries = [{ id: ++id, statement: 'RETURN 1' }];
    watch({ get: () => ({ entries }) as never, subscribe: () => () => {} })();
    expect(history().entries).toHaveLength(1);
  };

  beforeEach(() => {
    tab = new Map([['read-only', 'on']]);
    dark = false;
    page = { dataset: {} };
    local = emptied(() => kept);
    session = emptied(() => tab);
    vi.stubGlobal('localStorage', local);
    vi.stubGlobal('sessionStorage', session);
    vi.stubGlobal('document', { documentElement: page });
    vi.stubGlobal('matchMedia', () => ({ matches: dark }));
    save('one', 'RETURN 1');
    kept.set('left by another', 'x');
  });

  it('leaves a theme that was not chosen to follow the system', async () => {
    // A choice is held in the module: these have made none, whatever ran before.
    vi.resetModules();
    const fresh = await vi.importActual<typeof real>('../src/views/clear-data.tsx');
    const theme = await import('../src/state/theme.ts');
    fresh.clearLocalData();
    dark = true;
    expect(theme.current()).toBe('dark');
  });

  it('empties both stores and the history, and tells the drawer', () => {
    ran();
    const heard = vi.fn();
    const stop = subscribe(heard);
    expect(real.clearLocalData()).toBe(CLEARED);
    expect([...kept, ...tab]).toEqual([]);
    expect(history().entries).toEqual([]);
    expect(heard).toHaveBeenCalled();
    stop();
  });

  it('keeps the chosen theme on the page, and stores it no longer', () => {
    tab.set('theme', 'dark');
    page.dataset.theme = 'dark';
    real.clearLocalData();
    expect([...tab]).toEqual([]);
    expect(current()).toBe('dark');
  });

  it.each([
    ['the local store is not emptied', () => (local.clear = refused), 'tab'],
    ['the tab’s store is not emptied', () => (session.clear = refused), 'local'],
    ['the list is not removed', () => (local.removeItem = refused), 'both'],
  ])('says that not all is cleared, and clears the rest, where %s', (_, arrange, emptiedToo) => {
    ran();
    arrange();
    expect(real.clearLocalData()).toBe(NOT_CLEARED);
    expect(history().entries).toEqual([]);
    if (emptiedToo !== 'local') expect([...tab]).toEqual([]);
    if (emptiedToo !== 'tab') expect([...kept]).toEqual([]);
  });

  it('says so too where the stores may not be reached at all', () => {
    ran();
    Object.defineProperty(globalThis, 'localStorage', { configurable: true, get: refused });
    Object.defineProperty(globalThis, 'sessionStorage', { configurable: true, get: refused });
    expect(real.clearLocalData()).toBe(NOT_CLEARED);
    expect(history().entries).toEqual([]);
  });

  const drawn = () => draw(() => real.ClearData());

  it.each([
    ['none', () => clear(), 'This deletes this page’s history. No statement is saved.'],
    ['one', () => {}, 'This deletes 1 saved statement and this page’s history.'],
    [
      'two',
      () => save('two', 'RETURN 2'),
      'This deletes 2 saved statements and this page’s history.',
    ],
    [
      'damaged',
      () => put('not ours'),
      'This deletes what is stored for saved statements, and this page’s history.',
    ],
  ])('says what goes and what stays: %s', (_, arrange, goes) => {
    arrange();
    const { markup } = drawn();
    expect(markup).toContain(`<p>${goes} It cannot be undone. The database is not touched.</p>`);
    expect(markup).toContain('Results, parameters and the editor stay, and the theme');
    expect(markup).toContain('the theme follows the system and Read-only is off.');
    expect(markup).toContain(
      '<p>Other open tabs keep their history and results until they are closed.</p>',
    );
    expect(markup).toContain('<p role="status"></p>');
  });

  it('asks first, and clears only at the confirming press', () => {
    const [opener, cancel, confirm] = drawn().buttons;
    opener?.onClick({ detail: 1 });
    cancel?.onClick({ detail: 1 });
    expect(kept.size).toBe(2);
    confirm?.onClick({ detail: 2 });
    expect(kept.size).toBe(2);
    // By the keyboard.
    confirm?.onClick({ detail: 0 });
    expect(kept.size).toBe(0);
  });

  it('takes no held key on any of its buttons', () => {
    const { buttons } = drawn();
    expect(buttons).toHaveLength(3);
    for (const button of buttons) {
      expect(stops(button, true)).toBe(true);
      expect(stops(button, false)).toBe(false);
    }
  });
});
