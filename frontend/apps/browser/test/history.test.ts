import { createElement, isValidElement, type ReactNode } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
// Loaded before anything is stubbed: the editor's library looks at the document as it loads.
import '../src/format/text.ts';
import { createController, type Entry, press } from '../src/state/controller.ts';

const MIB = 1_048_576;
let history: typeof import('../src/state/history.ts');
let results: Entry[];
let publish: () => void;
let touched: string[];

/** The runs of a page, as the controller publishes them. */
const controller = {
  get: () => ({ entries: results }) as never,
  subscribe(listener: () => void) {
    publish = listener;
    return () => {
      publish = () => {};
    };
  },
};

let ids: number;
const result = (statement: string): Entry => ({ id: ++ids, statement });
/** Sends statements, each published as it is made. The feed keeps ten. */
function send(...statements: string[]) {
  for (const statement of statements) {
    results = [result(statement), ...results].slice(0, 10);
    publish();
  }
}
const end = (id: number, mark: NonNullable<Entry['end']>['mark']) => {
  results = results.map((r) => (r.id === id ? { ...r, end: { mark, said: [] } } : r));
  publish();
};
const statements = () => history.get().entries.map((entry) => entry.statement);
const many = (count: number) => Array.from({ length: count }, (_, i) => `RETURN ${i}`);

/** Anything read, written or called on it is noted. */
const watched = (name: string) =>
  new Proxy(
    {},
    {
      get: (_, key) => void touched.push(`${name}.${String(key)}`),
      set: (_, key) => touched.push(`${name}.${String(key)}`) > 0,
    },
  );

beforeEach(async () => {
  touched = [];
  for (const name of ['localStorage', 'sessionStorage', 'document', 'indexedDB', 'caches']) {
    vi.stubGlobal(name, watched(name));
  }
  vi.useFakeTimers({ toFake: ['Date'], now: 1000 });
  results = [];
  ids = 0;
  vi.resetModules();
  history = await import('../src/state/history.ts');
  history.watch(controller);
});
afterEach(() => {
  // No case may reach for anything that keeps.
  expect(touched).toStrictEqual([]);
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe('what is listed', () => {
  it('is each statement once, oldest first, with its time and nothing else of the result', () => {
    const table = { columns: ['secret'], rows: [] };
    results = [{ ...result('RETURN 1'), count: 3, table }];
    publish();
    vi.setSystemTime(2000);
    send('RETURN 1');
    publish();
    expect(history.get()).toEqual({
      entries: [
        { id: 1, statement: 'RETURN 1', mark: 'Running', at: 1000 },
        { id: 2, statement: 'RETURN 1', mark: 'Running', at: 2000 },
      ],
      dropped: false,
      unlisted: false,
    });
  });

  it('takes nothing but the mark of an end, then and when the result has gone', () => {
    send('A');
    vi.setSystemTime(2000);
    const table = { columns: ['secret'], rows: [] };
    const plan = { segments: [] } as unknown as NonNullable<Entry['plan']>;
    const ended = { mark: 'Complete' as const, said: ['a value'] };
    results = [{ ...(results[0] as Entry), end: ended, table, count: 3, plan }];
    publish();
    const listed = {
      entries: [{ id: 1, statement: 'A', mark: 'Complete', at: 1000 }],
      dropped: false,
      unlisted: false,
    };
    expect(history.get()).toStrictEqual(listed);
    results = [];
    publish();
    expect(history.get()).toStrictEqual(listed);
  });

  it('follows the runs of the page’s own controller', async () => {
    let finish: (result: unknown) => void = () => {};
    const start = () => ({
      mode: 'auto',
      deadlineMs: 20_000,
      done: new Promise((resolve) => {
        finish = resolve;
      }),
      released: new Promise(() => {}),
      stop: () => {},
    });
    const page = createController({ start: start as never }, (draw) => draw());
    vi.resetModules();
    history = await import('../src/state/history.ts');
    history.watch(page);
    page.run('RETURN 1');
    const listed = { id: 1, statement: 'RETURN 1', mark: 'Running', at: 1000 };
    expect(history.get().entries).toStrictEqual([listed]);
    finish({ kind: 'failure', failure: 'network', status: null, state: 'unknown' });
    await Promise.resolve();
    page.close(1);
    expect(page.get().entries).toStrictEqual([]);
    expect(history.get().entries).toStrictEqual([{ ...listed, mark: 'Outcome unknown' }]);
  });

  // Listed without the word, it would look as if the write had run, and running it again would.
  it('lists an explained write with its EXPLAIN, as it was sent', async () => {
    const start = () => ({
      mode: 'auto',
      done: new Promise(() => {}),
      released: new Promise(() => {}),
      stop: () => {},
    });
    const page = createController({ start: start as never }, (draw) => draw());
    history.watch(page);
    press(page, 'CREATE (:A)', () => ({}), 'EXPLAIN');
    expect(statements()).toEqual(['EXPLAIN CREATE (:A)']);
  });

  it('takes the mark of each run as it ends, and keeps it once the result has gone', () => {
    send('A', 'B');
    vi.setSystemTime(2000);
    end(1, 'Failed');
    expect(history.get().entries.map(({ mark, at }) => [mark, at])).toEqual([
      ['Failed', 1000],
      ['Running', 1000],
    ]);
    results = [];
    publish();
    expect(history.get().entries.map(({ mark }) => mark)).toEqual(['Failed', 'Running']);
    expect(statements()).toEqual(['A', 'B']);
  });

  it('includes what is shown when the watching begins, in the order it was sent', async () => {
    vi.resetModules();
    history = await import('../src/state/history.ts');
    results = [result('first'), result('second')].reverse();
    history.watch(controller);
    expect(statements()).toEqual(['first', 'second']);
    // Watching again lists nothing twice.
    history.watch(controller);
    expect(statements()).toEqual(['first', 'second']);
  });

  it('is in the order of the numbers, however the results are listed', () => {
    results = [result('first'), result('second'), result('third')];
    results = [results[0], results[2], results[1]] as Entry[];
    publish();
    expect(statements()).toEqual(['first', 'second', 'third']);
  });

  it('is told of once for each change, and not otherwise, until the listening stops', () => {
    const heard = vi.fn();
    const stop = history.subscribe(heard);
    const empty = history.get();
    publish();
    expect(history.get()).toBe(empty);
    send('A');
    const one = history.get();
    expect(one).not.toBe(empty);
    publish();
    expect(history.get()).toBe(one);
    expect(heard).toHaveBeenCalledTimes(1);
    end(1, 'Complete');
    history.clear();
    history.clear();
    expect(heard).toHaveBeenCalledTimes(3);
    stop();
    send('B');
    expect(heard).toHaveBeenCalledTimes(3);
  });

  it('gets no more once the watching stops', () => {
    const stop = history.watch(controller);
    stop();
    send('A');
    expect(statements()).toEqual([]);
  });
});

describe('the limits', () => {
  it('are 200 entries and 1 MiB', () => {
    expect([history.MAX_ENTRIES, history.MAX_BYTES]).toEqual([200, MIB]);
  });

  it('hold 200 entries, and the 201st lets the oldest go and says so', () => {
    send(...many(200));
    expect(history.get().entries).toHaveLength(200);
    expect(history.get().dropped).toBe(false);
    send('the 201st');
    expect(statements()).toEqual([...many(200).slice(1), 'the 201st']);
    expect(history.get().dropped).toBe(true);
    // A change that lets nothing go leaves it said.
    end(201, 'Complete');
    expect(history.get().entries.at(-1)?.mark).toBe('Complete');
    expect(history.get().dropped).toBe(true);
    // It is said until the list is emptied.
    results = [];
    send('later');
    expect(history.get().dropped).toBe(true);
    history.clear();
    expect(history.get().dropped).toBe(false);
  });

  it.each([
    ['one byte each', 'a', MIB],
    ['two bytes each', 'é', MIB / 2],
    ['four bytes each', '\u{1f600}', MIB / 4],
  ])('hold 1 MiB of text, and one byte more lets the oldest go, %s', (_, character, count) => {
    const most = character.repeat(count - 1);
    send(most, character);
    expect(history.get().entries).toHaveLength(2);
    expect(history.get().dropped).toBe(false);
    send('a');
    expect(statements()).toEqual([character, 'a']);
    expect(history.get().dropped).toBe(true);
  });

  it('let go as many of the oldest as it takes', () => {
    send('a', 'b', 'c', 'd'.repeat(MIB - 1));
    expect(statements()).toEqual(['c', 'd'.repeat(MIB - 1)]);
  });

  it.each([
    ['a', 'a'.repeat(MIB)],
    ['é', 'é'.repeat(MIB / 2)],
  ])('list a statement of 1 MiB, and not one a byte over, keeping the rest: %s', (_, full) => {
    send('A', `${full}a`);
    expect(statements()).toEqual(['A']);
    expect(history.get()).toMatchObject({ dropped: false, unlisted: true });
    end(2, 'Complete');
    expect(history.get().unlisted).toBe(true);
    send('B');
    expect(history.get().unlisted).toBe(true);
    expect(statements()).toEqual(['A', 'B']);
    send(full);
    expect(statements()).toEqual([full]);
    expect(history.get().unlisted).toBe(true);
    history.clear();
    expect(history.get().unlisted).toBe(false);
    send(full);
    expect(history.get().unlisted).toBe(false);
    send(`${full}a`);
    history.clear();
    publish();
    expect(history.get()).toStrictEqual({ entries: [], dropped: false, unlisted: false });
  });
});

describe('clearing', () => {
  it('empties the list, and lists nothing again that is still shown', () => {
    send('ended', 'running');
    end(1, 'Complete');
    history.clear();
    expect(history.get()).toEqual({ entries: [], dropped: false, unlisted: false });
    publish();
    expect(history.get()).toStrictEqual({ entries: [], dropped: false, unlisted: false });
    end(2, 'Stopped');
    expect(statements()).toEqual([]);
    history.watch(controller);
    expect(statements()).toEqual([]);
    send('next');
    expect(statements()).toEqual(['next']);
  });
});

/** Draws what it is given, and so gives the hooks of what is called there a place. */
const Probe = ({ draw }: { draw: () => ReactNode }) => draw();

describe('the drawer', () => {
  type Press = {
    onClick: (event: { detail: number }) => void;
    onMouseDown: (event: { detail: number; preventDefault: () => void }) => void;
  };
  let put: ReturnType<typeof vi.fn<(statement: string) => void>>;
  let insert: ReturnType<typeof vi.fn<(text: string) => void>>;

  /** The panel drawn to text, and what its buttons do, the first listed first. */
  async function draw() {
    const { HistoryPanel } = await import('../src/views/history-panel.tsx');
    let tree: ReactNode;
    const markup = renderToStaticMarkup(
      createElement(Probe, {
        draw: () => {
          tree = HistoryPanel({ put, insert });
          return tree;
        },
      }),
    );
    const presses: Press[] = [];
    const walk = (node: ReactNode) => {
      if (Array.isArray(node)) node.forEach(walk);
      else if (isValidElement<Press & { children?: ReactNode }>(node)) {
        if (node.type === 'button') presses.push(node.props);
        else walk(node.props.children);
      }
    };
    walk(tree);
    const text = markup.replace(/<svg.*?<\/svg>/g, '').replace(/<[^>]*>/g, '');
    return { markup, text, presses };
  }

  const NONE = 'Nothing listed. Statements you run from now on are listed here.';
  const HINT = 'Choose a statement to put it in the editor. It is not run.';
  const KEPT =
    'Kept until this page is reloaded or closed. Parameter values and results are not kept.';
  const DROPPED =
    'The oldest statements have been removed: history holds at most 200 statements and 1 MiB of text.';
  const UNLISTED = 'A statement larger than 1 MiB was not listed.';

  beforeEach(() => {
    put = vi.fn();
    insert = vi.fn();
  });

  it('says that there is nothing yet, and how long what comes is kept', async () => {
    const { markup, text, presses } = await draw();
    expect(text).toBe(`${NONE}${KEPT}`);
    expect(markup).toContain('<div role="status"></div>');
    expect(presses).toEqual([]);
  });

  it('lists the newest first, each with its mark and its time of day', async () => {
    vi.setSystemTime(new Date(2026, 0, 2, 0, 5));
    send('A');
    vi.setSystemTime(new Date(2026, 0, 2, 14, 32));
    send('B');
    end(1, 'Failed');
    const { markup, text } = await draw();
    expect(text).toBe(`${HINT}Running 14:32 BFailed 00:05 A${KEPT}`);
    expect(markup).toContain('<ul aria-label="Statements run on this page">');
    expect(markup).toContain(`dateTime="${new Date(2026, 0, 2, 14, 32).toISOString()}"`);
  });

  it('draws a statement as text, its controls as escapes and its strings apart', async () => {
    send("RETURN '<img src=x>\u202e'");
    const { markup } = await draw();
    expect(markup).not.toContain('<img');
    expect(markup).not.toContain('\u202e');
    expect(markup).toContain(
      '<bdi>&#x27;&lt;img src=x&gt;<span class="escaped">\\u202E</span>&#x27;</bdi>',
    );
  });

  it('draws 200 characters of a statement, and says how many more there are', async () => {
    send('a'.repeat(200));
    expect((await draw()).text).not.toContain('more character');
    send(`${'b'.repeat(200)}cut`);
    const { text } = await draw();
    expect(text).toContain(`${'b'.repeat(200)}… 3 more characters`);
    expect(text).not.toContain('bcut');
  });

  it('puts the whole statement in the editor once, and inserts nothing', async () => {
    const long = `RETURN 1 //${'x'.repeat(300)}`;
    send('A', long);
    const [newest, oldest] = (await draw()).presses;
    newest?.onClick({ detail: 1 });
    newest?.onClick({ detail: 2 });
    // By the keyboard.
    oldest?.onClick({ detail: 0 });
    expect(put.mock.calls).toEqual([[long], ['A']]);
    expect(insert).not.toHaveBeenCalled();
    const preventDefault = vi.fn();
    newest?.onMouseDown({ detail: 1, preventDefault });
    expect(preventDefault).not.toHaveBeenCalled();
    newest?.onMouseDown({ detail: 2, preventDefault });
    expect(preventDefault).toHaveBeenCalledTimes(1);
  });

  it('says when the oldest have gone', async () => {
    send(...many(201));
    const { text } = await draw();
    expect(text).toContain(DROPPED);
    expect(text).not.toContain(UNLISTED);
  });

  it('says when a statement was too large, also with nothing listed', async () => {
    send('a'.repeat(MIB + 1));
    const { text } = await draw();
    expect(text).toBe(`${UNLISTED}${NONE}${KEPT}`);
  });
});
