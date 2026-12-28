import { history, undo } from '@codemirror/commands';
import { EditorSelection, EditorState } from '@codemirror/state';
import { type createClient, RunRefused, type RunResult } from '@grax/client';
import { type Cell, WireError } from '@grax/wire';
import { createElement, type ReactNode } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it, vi } from 'vitest';
import { App, bring, newestOf } from '../src/app.tsx';
import { Editor, insertion } from '../src/editor.tsx';
import { CAP, createController, type Entry, KEPT, PINS, press } from '../src/state/controller.ts';
import * as past from '../src/state/history.ts';
import type { Read } from '../src/state/params.ts';
import type { Read as SchemaRead } from '../src/state/schema.ts';
import { Card } from '../src/views/card.tsx';

const held = vi.hoisted(() => ({ schema: { state: 'unread' } as { state: string } }));
vi.mock('../src/state/schema.ts', async (original) => ({
  ...(await original<object>()),
  get: () => held.schema,
}));
// The browser's own theme is not there to be asked.
vi.mock('../src/views/theme-button.tsx', () => ({ ThemeButton: () => null }));

// Each stands for itself where its place is, and says what it was given.
vi.mock('../src/views/params.tsx', () => ({
  Params: ({ children }: { children?: ReactNode }) => ['[params]', children],
}));
vi.mock('../src/views/save.tsx', () => ({
  Save: ({ text }: { text: () => string }) => `[save ${JSON.stringify(text())}]`,
}));
vi.mock('../src/views/download.tsx', () => ({
  Download: ({ entry }: { entry: { id: number } }) => `[download ${entry.id}]`,
  DownloadDialog: () => '[dialog]',
}));
vi.mock('../src/views/card-pin.tsx', () => ({
  CardPin: ({ entry, controller }: { entry: { id: number }; controller: object }) =>
    `[pin ${entry.id} ${typeof controller}]`,
}));

type Start = ReturnType<typeof createClient>['start'];

/** A client whose runs end, and are released, when the test says. */
function fake(storage?: Parameters<typeof createController>[2]) {
  const sent: Parameters<Start>[0][] = [];
  const ends: ((result: RunResult) => void)[] = [];
  const releases: ((released?: object) => void)[] = [];
  const sinks: Parameters<Start>[1][] = [];
  /** What is to run before the next drawing. */
  const frames: (() => void)[] = [];
  /** By the number of the run, what was asked of it. */
  const asked: string[] = [];
  let thrown: Error | undefined;
  const client = {
    start(...[input, sink]: Parameters<Start>) {
      if (thrown) throw thrown;
      sent.push(input);
      sinks.push(sink);
      const run = sent.length;
      const done = new Promise<RunResult>((resolve) => ends.push(resolve));
      const released = new Promise<object>((resolve) =>
        releases.push((given = {}) => resolve(given)),
      );
      const stop = () => asked.push(`stop ${run}`);
      const close = () => asked.push(`close ${run}`);
      // As the client's: a read is sent the most, every other mode the client's default.
      const { mode } = input;
      const deadlineMs = mode === 'read' ? 300_000 : (input.deadlineMs ?? 20_000);
      return { mode, deadlineMs, done, released, stop, close } as unknown as ReturnType<Start>;
    },
  };
  const controller = createController(client, (draw) => frames.push(draw), storage);
  /** Ends a run, the newest if none is named, and keeps its place. */
  const give = async (result: RunResult, run = sent.length) => {
    ends[run - 1]?.(result);
    await Promise.resolve();
  };
  const answer = (run = sent.length) => {
    const result = { kind: 'failure', failure: 'network', status: null, state: 'unknown' };
    return give(result as RunResult, run);
  };
  const release = async (run = sent.length, released?: object) => {
    releases[run - 1]?.(released);
    await Promise.resolve();
  };
  const end = async (run = sent.length) => {
    await answer(run);
    await release(run);
  };
  const refuse = (error?: Error) => {
    thrown = error;
  };
  return { sinks, frames, controller, sent, asked, give, answer, release, end, refuse };
}

describe('the controller', () => {
  it('sends the statement as it is, once, outside read mode, with no deadline of its own', () => {
    const { controller, sent } = fake();
    controller.run('  RETURN 1 \n');
    expect(sent).toEqual([{ statement: '  RETURN 1 \n', mode: 'auto' }]);
    expect(controller.get()).toMatchObject({ full: false, entries: [{ id: 1 }] });
  });

  it('words the end by what was sent, the deadline that the client asks for among it', async () => {
    const { controller, give } = fake();
    controller.run('a');
    const end = { body: { kind: 'reason', reason: 'deadline' }, lone: true };
    await give({ kind: 'terminal', end, state: 'deadline', status: 200 } as unknown as RunResult);
    expect(controller.get().entries[0]?.end?.said).toEqual([
      'The server ended the answer at the time limit. The page asked for 20 s.',
      'No nodes, relationships or properties were changed.',
      'If this statement only reads, turn on Read-only and run it again. A read-only run asks for up to 5 minutes.',
    ]);
  });

  it('runs three at once and sends no fourth until one is released', async () => {
    const { controller, sent, answer, release } = fake();
    for (const statement of ['a', 'a', 'b']) controller.run(statement);
    expect([sent.length, controller.get().full]).toEqual([3, true]);
    controller.run('c');
    // Ended is not released: its cancel may be on its way.
    await answer(2);
    controller.run('c');
    expect([sent.length, controller.get().full]).toEqual([3, true]);
    await release(2);
    expect(controller.get().full).toBe(false);
    controller.run('c');
    expect([sent.length, controller.get().full]).toEqual([4, true]);
  });

  it('asks a running statement to stop, once, and never closes it', async () => {
    const { controller, asked, answer } = fake();
    controller.run('a');
    controller.run('b');
    controller.stop(1);
    controller.stop(1);
    expect(asked).toEqual(['stop 1']);
    expect(controller.get().entries.map(({ stopping }) => stopping)).toEqual([undefined, true]);
    await answer(1);
    await answer(2);
    expect(controller.get().entries[1]).not.toHaveProperty('stopping');
    // One that has ended has nothing to stop.
    controller.stop(1);
    controller.stop(2);
    expect(asked).toEqual(['stop 1']);
  });

  it('lets the oldest finished result go, and a removed one keeps its place', async () => {
    const { controller, sent, answer, end } = fake();
    controller.run('running');
    controller.run('unreleased');
    await answer(2);
    for (let n = 3; n <= KEPT + 1; n++) {
      controller.run(`${n}`);
      await end(n);
    }
    // The first runs still, so the second, which had ended, is what went.
    const kept = controller.get().entries.map(({ statement }) => statement);
    expect([kept.length, kept.at(-1), kept.includes('unreleased')]).toEqual([
      KEPT,
      'running',
      false,
    ]);
    // Its place and that of the first are taken still: there is room for one.
    controller.run('third');
    expect(controller.get().full).toBe(true);
    controller.run('fourth');
    expect(sent).toHaveLength(KEPT + 2);
  });

  it('publishes a new snapshot at the start and at the end, and keeps the other entries', async () => {
    const { controller, end } = fake();
    let published = 0;
    const stop = controller.subscribe(() => published++);
    const empty = controller.get();
    controller.run('a');
    await end();
    controller.run('b');
    const running = controller.get();
    expect(controller.get()).toBe(running);
    await end();
    const after = controller.get();
    // A start, an end and a release of each.
    expect([published, empty.entries.length]).toEqual([6, 0]);
    expect(after).not.toBe(running);
    expect(after.entries[1]).toBe(running.entries[1]);
    expect(after.entries[0]).not.toBe(running.entries[0]);
    expect(after.entries.map(({ statement }) => statement)).toEqual(['b', 'a']);
    expect(after.entries[0]?.end?.mark).toBe('Outcome unknown');
    stop();
    controller.run('c');
    expect(published).toBe(6);
  });

  it(`keeps ${KEPT} results, lets the oldest go and says so`, async () => {
    const { controller, end } = fake();
    for (let n = 1; n <= KEPT; n++) {
      controller.run(`${n}`);
      await end();
    }
    expect(controller.get().removed).toBe('');
    controller.run('more');
    // The new one runs: what went is the oldest, which had ended.
    const { entries, removed } = controller.get();
    expect(entries.map(({ statement }) => statement)).toEqual([
      'more',
      '10',
      '9',
      '8',
      '7',
      '6',
      '5',
      '4',
      '3',
      '2',
    ]);
    expect(removed).toBe(
      'The oldest result that is not pinned was removed. This page keeps 10, and the pinned ones.',
    );
  });

  it.each([
    [new RunRefused(), /Three runs still take up the places/],
    [
      new WireError('invalid-member'),
      /^Not sent: the statement or its parameters are too large or cannot be sent\.$/,
    ],
  ])('says why %s made no result, until a press that does', (error, words) => {
    const { controller, refuse } = fake();
    refuse(error);
    controller.run('a');
    expect(controller.get()).toMatchObject({ entries: [], full: false });
    expect(controller.get().refused).toMatch(words);
    refuse();
    controller.run('a');
    expect(controller.get().refused).toBe('');
  });

  it('keeps the columns and rows of a whole answer, and nothing of another end', async () => {
    const { controller, give, release } = fake();
    const rows = [[1]];
    const body = { kind: 'write', columns: ['a'], rows };
    const of = async (end: object) => {
      controller.run('a');
      await give({ state: 'complete', ...end } as RunResult);
      await release();
      return controller.get().entries[0]?.table;
    };
    const response = (body: object) => ({ kind: 'response', response: { body }, rowsDropped: 0 });
    expect(await of(response(body))).toEqual({ columns: ['a'], rows });
    expect((await of(response(body)))?.rows).toBe(rows);
    expect(await of(response({ ...body, rows: [] }))).toBeUndefined();
    expect(await of(response({ ...body, columns: [], rows: [[]] }))).toBeUndefined();
    expect(await of(response({ kind: 'committed' }))).toBeUndefined();
    expect(await of({ kind: 'failure', failure: 'network' })).toBeUndefined();
  });

  it('keeps the plan of an answer that is one, and nothing of an index or a commit', async () => {
    const { controller, give, release } = fake();
    const of = async (body: object) => {
      controller.run('a');
      const response = { kind: 'response', response: { body }, rowsDropped: 0 };
      await give({ state: 'complete', ...response } as unknown as RunResult);
      await release();
      const { table, plan } = controller.get().entries[0] ?? {};
      return { table, plan };
    };
    const plan = { segments: [{ profile: null }] };
    expect((await of({ kind: 'plan', plan })).plan).toBe(plan);
    expect((await of({ kind: 'plan', plan })).table).toBeUndefined();
    const none = { table: undefined, plan: undefined };
    expect(await of({ kind: 'ddl', jobId: 1, state: 'building' })).toEqual(none);
    expect(await of({ kind: 'committed' })).toEqual(none);
  });

  it('keeps what a run that failed had of its plan, and no plan where it had none', async () => {
    const { controller, give, release } = fake();
    const of = async (partialPlan: object | null) => {
      controller.run('PROFILE a');
      const error = { code: 'INTERNAL', message: 'x', partialPlan };
      await give({ kind: 'refused', error, state: 'failed' } as unknown as RunResult);
      await release();
      return controller.get().entries[0];
    };
    const plan = { segments: [] };
    const kept = await of(plan);
    expect(kept?.plan).toBe(plan);
    expect([kept?.end?.mark, kept?.table]).toEqual(['Failed', undefined]);
    expect(await of(null)).not.toHaveProperty('plan');
  });

  it('passes on what it does not know', () => {
    const { controller, refuse } = fake();
    refuse(new TypeError('no'));
    expect(() => controller.run('a')).toThrow('no');
  });
});

describe('the rows of a read', () => {
  const ROW = [{ type: 'int' as const, value: 1 }];
  const complete = { kind: 'stream', state: 'complete', end: { body: { kind: 'clean' } } };
  const of = () => {
    const made = fake();
    let published = 0;
    made.controller.subscribe(() => published++);
    /** Starts a run whose header has arrived. */
    const run = (bytes = 0) => {
      made.controller.run('a');
      const sink = made.sinks.at(-1);
      sink?.header(['a'], bytes);
      return {
        rows: (bytes = 0, rows = 1) => sink?.rows(Array(rows).fill(ROW), Array(rows).fill(bytes)),
      };
    };
    const draw = () => {
      for (const frame of made.frames.splice(0)) frame();
    };
    const ids = () => made.controller.get().entries.map(({ id }) => id);
    return { ...made, run, draw, ids, published: () => published };
  };
  const end = (made: ReturnType<typeof of>, n: number) =>
    made.give(complete as unknown as RunResult, n);

  it('are published once a frame, however many deliveries came before it', () => {
    const made = of();
    const first = made.run();
    const before = made.controller.get().entries[0];
    const published = made.published();
    first.rows();
    first.rows(0, 2);
    expect([made.frames.length, made.published()]).toEqual([1, published]);
    expect(made.controller.get().entries[0]).toBe(before);
    made.draw();
    expect(made.published()).toBe(published + 1);
    expect(made.controller.get().entries[0]).toMatchObject({ count: 3 });
    first.rows();
    made.draw();
    expect(made.controller.get().entries[0]).toMatchObject({ count: 4 });
  });

  it('are all there at the end of the run, frame or no frame', async () => {
    const made = of();
    const first = made.run();
    first.rows(0, 2);
    await end(made, 1);
    expect(made.controller.get().entries[0]).toMatchObject({
      count: 2,
      table: { columns: ['a'], rows: [ROW, ROW] },
      end: { mark: 'Complete', said: [] },
    });
    const published = made.published();
    made.draw();
    expect(made.published()).toBe(published);
  });

  it('change only their own entry', () => {
    const made = of();
    made.run().rows();
    made.draw();
    const older = made.controller.get().entries[0];
    made.run().rows();
    made.draw();
    expect(made.controller.get().entries[1]).toBe(older);
  });

  it('that are none leave no table, and the end says so', async () => {
    const made = of();
    made.run();
    await end(made, 1);
    const entry = made.controller.get().entries[0];
    expect(entry?.table).toBeUndefined();
    expect(entry?.end?.said).toEqual(['The statement completed with no rows to show.']);
  });

  it('go each to their own table, however the deliveries of three runs are mixed', async () => {
    const made = fake();
    const value = (n: number) => [{ type: 'int' as const, value: n }];
    const run = () => {
      made.controller.run('a');
      const sink = made.sinks.at(-1);
      sink?.header(['a'], 0);
      return (...values: number[]) =>
        sink?.rows(
          values.map(value),
          values.map(() => 0),
        );
    };
    const first = run();
    first(11);
    const second = run();
    second(21);
    first(12, 13);
    const third = run();
    third(31);
    second(22);
    first(14);
    for (const frame of made.frames.splice(0)) frame();
    second(23);
    third(32);
    for (const n of [2, 3, 1]) await made.give(complete as unknown as RunResult, n);
    const tables = made.controller.get().entries.map(({ table, count }) => [count, table?.rows]);
    expect(tables).toEqual([
      [2, [31, 32].map(value)],
      [3, [21, 22, 23].map(value)],
      [4, [11, 12, 13, 14].map(value)],
    ]);
  });

  it('that are none count for nothing once the run has ended', async () => {
    const made = of();
    made.run(CAP);
    await end(made, 1);
    made.run().rows(1);
    expect([made.ids(), made.controller.get().removed]).toEqual([[2, 1], '']);
  });

  it('keep to the cap on each delivery, the oldest ended result going first', async () => {
    const made = of();
    const part = CAP / 4;
    for (const n of [1, 2, 3]) {
      made.run().rows(part);
      await end(made, n);
      await made.release(n);
    }
    const fourth = made.run();
    fourth.rows(part);
    expect([made.ids(), made.controller.get().removed]).toEqual([[4, 3, 2, 1], '']);
    fourth.rows(1);
    expect(made.ids()).toEqual([4, 3, 2]);
    expect(made.controller.get().removed).toBe(
      'The oldest streamed results that are not pinned were removed. This page keeps at most 150 MiB of streamed result data.',
    );
    // A header counts too.
    made.run(2 * part);
    expect(made.ids()).toEqual([5, 4]);
  });

  it('keep a running result, though it is the oldest', async () => {
    const made = of();
    const running = made.run();
    running.rows(CAP / 2);
    const ended = made.run();
    ended.rows(CAP / 2);
    await end(made, 2);
    await made.release(2);
    made.run().rows(1);
    expect(made.ids()).toEqual([3, 1]);
    made.draw();
    expect(made.controller.get().entries[1]).toMatchObject({ count: 1 });
  });

  it('of a result that is let go are not kept, and its release still frees its place', async () => {
    const made = of();
    for (let n = 1; n <= KEPT; n++) {
      made.run().rows(1);
      await end(made, n);
      if (n > 1) await made.release(n);
    }
    made.run();
    expect(made.ids()).not.toContain(1);
    await made.release(1);
    expect(made.ids()).toHaveLength(KEPT);
    // Its bytes are gone with it: this fills the cap to the last one, and nothing more goes.
    made.sinks.at(-1)?.rows([ROW], [CAP - (KEPT - 1)]);
    expect(made.ids()).toHaveLength(KEPT);
  });
});

describe('closing a result', () => {
  const complete = { kind: 'stream', state: 'complete', end: { body: { kind: 'clean' } } };
  const ended = async (made: ReturnType<typeof fake>, n: number) =>
    made.give(complete as unknown as RunResult, n);
  const ids = (made: ReturnType<typeof fake>) => made.controller.get().entries.map(({ id }) => id);

  it('takes it from the page and asks nothing of its run', async () => {
    const made = fake();
    made.controller.run('a');
    made.controller.run('b');
    await ended(made, 1);
    made.controller.close(1);
    expect([ids(made), made.asked]).toEqual([[2], []]);
  });

  it('does nothing to one that runs, or to one that is not there', () => {
    const made = fake();
    made.controller.run('a');
    const before = made.controller.get();
    made.controller.close(1);
    made.controller.close(9);
    expect(made.controller.get()).toBe(before);
  });

  it('keeps the place of a run that is not released, until it is', async () => {
    const made = fake();
    for (const statement of ['a', 'b', 'c']) made.controller.run(statement);
    await ended(made, 2);
    made.controller.close(2);
    made.controller.run('d');
    expect([ids(made), made.sent.length, made.controller.get().full]).toEqual([[3, 1], 3, true]);
    await made.release(2);
    expect(made.controller.get().full).toBe(false);
  });

  it('lets go of its rows: they count for nothing, and more of them are not taken', async () => {
    const made = fake();
    const run = async (n: number) => {
      made.controller.run('a');
      made.sinks.at(-1)?.header(['a'], 0);
      made.sinks.at(-1)?.rows([[null]], [CAP / 2]);
      await ended(made, n);
      await made.release(n);
    };
    await run(1);
    made.controller.close(1);
    made.sinks[0]?.rows([[null]], [CAP]);
    await run(2);
    await run(3);
    expect([ids(made), made.controller.get().removed]).toEqual([[3, 2], '']);
  });
});

/** A storage of a tab, holding what it is given. */
function tab(held: Record<string, string> = {}) {
  const storage = {
    getItem: (key: string) => held[key] ?? null,
    setItem: (key: string, value: string) => {
      held[key] = value;
    },
  };
  return { held, storage: () => storage };
}

const refusal = () => {
  throw new Error('denied');
};

describe('read-only', () => {
  it('is off in a new tab, holds for the runs that follow and is kept for the tab', async () => {
    const { held, storage } = tab();
    const { controller, sent, end } = fake(storage);
    expect(controller.get().readOnly).toBe(false);
    controller.run('a');
    controller.setReadOnly(true);
    controller.run('b');
    expect(sent.map(({ mode }) => mode)).toEqual(['auto', 'read']);
    expect(controller.get()).toMatchObject({ readOnly: true });
    // Each result says how it was run, whatever the switch says by now.
    controller.setReadOnly(false);
    await end(1);
    await end(2);
    expect(controller.get().entries.map(({ id, readOnly }) => [id, readOnly])).toEqual([
      [2, true],
      [1, undefined],
    ]);
    controller.setReadOnly(true);
    expect(fake(storage).controller.get().readOnly).toBe(true);
    controller.setReadOnly(false);
    expect(fake(storage).controller.get().readOnly).toBe(false);
    expect(Object.keys(held)).toHaveLength(1);
  });

  it('is off where something else than what it keeps is stored', () => {
    expect(fake(tab({ 'read-only': 'yes' }).storage).controller.get().readOnly).toBe(false);
  });

  it.each([
    ['there is none', () => undefined],
    ['asking for it throws', refusal],
    ['using it throws', () => ({ getItem: refusal, setItem: refusal })],
  ])('is off, and can still be turned on, where %s', (_, storage) => {
    const { controller, sent } = fake(storage);
    expect(controller.get().readOnly).toBe(false);
    controller.setReadOnly(true);
    controller.run('a');
    expect(controller.get().readOnly).toBe(true);
    expect(sent).toEqual([{ statement: 'a', mode: 'read' }]);
  });

  it('words the end of a read by the mode it was sent in, with the deadline that the run says', async () => {
    const { controller, give } = fake();
    controller.setReadOnly(true);
    controller.run('a');
    const end = { body: { kind: 'reason', reason: 'deadline' }, lone: true };
    await give({ kind: 'terminal', end, state: 'deadline', status: 200 } as unknown as RunResult);
    // Outside read mode this end would go on to say that nothing was changed.
    expect(controller.get().entries[0]?.end?.said).toEqual([
      'The server ended the answer at the time limit. The page asked for 300 s.',
      'The console asks for up to 5 minutes. Narrow the statement or add a LIMIT.',
    ]);
  });
});

describe('a run is sent once', () => {
  it('for each call, and for nothing that happens to it afterwards', async () => {
    const { controller, sent, sinks, give, release, frames } = fake();
    controller.run('a');
    sinks[0]?.header(['x'], 1);
    sinks[0]?.rows([[{ type: 'int' as const, value: 1 }]], [1]);
    frames.shift()?.();
    await give({ kind: 'failure', failure: 'network', status: null, state: 'unknown' } as never);
    await release();
    controller.stop(1);
    controller.setReadOnly(true);
    controller.close(1);
    expect(sent).toHaveLength(1);
    controller.run('a');
    expect(sent).toHaveLength(2);
  });
});

describe('once the server speaks another wire version', () => {
  const SENTENCE = 'This server and this page speak different wire versions. Reload the page.';
  const MISMATCH = { cancel: 'version-mismatch' };
  const mismatch = { kind: 'version-mismatch', source: 'answer', state: 'unknown', status: 200 };
  const complete = { kind: 'stream', state: 'complete', end: { body: { kind: 'clean' } } };
  const said = (controller: ReturnType<typeof createController>) =>
    controller.get().entries.map(({ end }) => end?.said.filter((each) => each === SENTENCE).length);

  it('sends nothing more, however it was learned from an answer', async () => {
    const { controller, sent, give, release } = fake();
    expect(controller.get().stale).toBe(false);
    controller.run('a');
    await give(mismatch as unknown as RunResult);
    expect(controller.get().stale).toBe(true);
    controller.run('b');
    await release();
    controller.run('b');
    expect(sent).toHaveLength(1);
    expect(said(controller)).toEqual([1]);
  });

  it.each([
    ['gave up', { kind: 'failure', failure: 'stopped', status: null, state: 'unknown' }],
    ['completed', complete],
  ])('says it once of a run that %s, learned from its cancel', async (_, result) => {
    const { controller, sent, give, release } = fake();
    controller.run('a');
    controller.stop(1);
    await give(result as unknown as RunResult);
    expect(controller.get().stale).toBe(false);
    await release(1, MISMATCH);
    expect(controller.get()).toMatchObject({ stale: true, full: false });
    expect(said(controller)).toEqual([1]);
    controller.run('b');
    expect(sent).toHaveLength(1);
  });

  it('does not say it twice of a result whose answer said it', async () => {
    const { controller, give, release } = fake();
    controller.run('a');
    await give(mismatch as unknown as RunResult);
    await release(1, MISMATCH);
    expect(said(controller)).toEqual([1]);
  });

  it('is stale still for the cancel of a result that is gone', async () => {
    const { controller, give, release } = fake();
    controller.run('a');
    await give(complete as unknown as RunResult);
    controller.close(1);
    await release(1, MISMATCH);
    expect(controller.get()).toMatchObject({ stale: true, entries: [] });
  });
});

describe('a raised time limit', () => {
  it('is sent with the next run that is started, and with no other', () => {
    const { controller, sent } = fake();
    expect(controller.get().limitMs).toBe(20_000);
    controller.setLimit(60_000);
    controller.run('a');
    expect(controller.get().limitMs).toBe(20_000);
    controller.run('b');
    expect(sent).toEqual([
      { statement: 'a', mode: 'auto', deadlineMs: 60_000 },
      { statement: 'b', mode: 'auto' },
    ]);
  });

  it.each([
    ['refuses the run', new RunRefused()],
    ['cannot send it', new WireError('invalid-member')],
  ])('is kept where the client %s', (_, error) => {
    const { controller, sent, refuse } = fake();
    controller.setLimit(120_000);
    refuse(error);
    controller.run('a');
    expect(controller.get().limitMs).toBe(120_000);
    refuse();
    controller.run('a');
    expect(sent).toEqual([{ statement: 'a', mode: 'auto', deadlineMs: 120_000 }]);
  });

  it('is kept while nothing is sent: every place taken, or the page stale', async () => {
    const full = fake();
    for (const statement of ['a', 'b', 'c']) full.controller.run(statement);
    full.controller.setLimit(60_000);
    full.controller.run('d');
    expect([full.sent.length, full.controller.get().limitMs]).toEqual([3, 60_000]);

    const stale = fake();
    stale.controller.run('a');
    await stale.give({ kind: 'version-mismatch', source: 'answer', state: 'unknown' } as never);
    stale.controller.setLimit(60_000);
    stale.controller.run('b');
    expect([stale.sent.length, stale.controller.get().limitMs]).toEqual([1, 60_000]);
  });

  it('is given up when Read-only is turned on, and a read is sent none', () => {
    const { controller, sent } = fake();
    controller.setLimit(300_000);
    controller.setReadOnly(true);
    expect(controller.get().limitMs).toBe(20_000);
    controller.run('a');
    controller.setReadOnly(false);
    controller.run('b');
    expect(sent).toEqual([
      { statement: 'a', mode: 'read' },
      { statement: 'b', mode: 'auto' },
    ]);
  });
});

describe('a raised time limit and Explain', () => {
  it.each(['EXPLAIN RETURN 1', ' explain RETURN 1'])(
    'is not used up by %j, and holds for the run after it',
    (explained) => {
      const { controller, sent } = fake();
      controller.setLimit(120_000);
      controller.run(explained);
      expect(sent[0]).not.toHaveProperty('deadlineMs');
      expect(controller.get().limitMs).toBe(120_000);
      controller.run('PROFILE RETURN 1');
      expect(sent[1]).toMatchObject({ deadlineMs: 120_000 });
      expect(controller.get().limitMs).toBe(20_000);
    },
  );
});

describe('the parameters of a press', () => {
  const int = (value: number): Cell => ({ type: 'int', value });
  const given = () => new Map([['a', int(1)]]);

  it('are sent with the statement, and none where there are none', () => {
    const { controller, sent } = fake();
    const params = given();
    controller.run('a', params);
    controller.run('b');
    expect(sent[0]).toEqual({ statement: 'a', mode: 'auto', params });
    expect(sent[1]).not.toHaveProperty('params');
  });

  it('are read at the press, once, and are what a later answer sends', () => {
    const { controller, sent } = fake();
    let held = given();
    const read = vi.fn((): Read => ({ params: held }));
    const { asked } = press(controller, 'PROFILE RETURN $a', read);
    expect([asked?.statement, sent]).toEqual(['PROFILE RETURN $a', []]);
    // Edited while the question is open.
    held = new Map([['a', int(2)]]);
    asked?.run();
    expect(sent).toEqual([{ statement: 'PROFILE RETURN $a', mode: 'auto', params: given() }]);
    expect(read).toHaveBeenCalledTimes(1);
  });

  it.each(['RETURN $a', 'PROFILE RETURN $a'])(
    'that are at fault send and ask nothing: %s',
    (at) => {
      const { controller, sent } = fake();
      expect(press(controller, at, () => ({ problem: 'Row 1.' }))).toEqual({ problem: 'Row 1.' });
      expect(sent).toEqual([]);
    },
  );

  it('are sent at once where nothing is asked', () => {
    const { controller, sent } = fake();
    expect(press(controller, 'a', () => ({ params: given() }))).toEqual({});
    controller.setReadOnly(true);
    expect(press(controller, 'PROFILE a', () => ({}))).toEqual({});
    expect(sent.map(({ statement, params }) => [statement, params])).toEqual([
      ['a', given()],
      ['PROFILE a', undefined],
    ]);
  });
});

describe('a press of Explain or Profile', () => {
  const params = () => new Map<string, Cell>([['a', { type: 'int', value: 1 }]]);
  const read = () => ({ params: params() });
  const statement = 'CREATE (:A {a: $a})';

  it('sends an explained write at once, with its parameters', () => {
    const { controller, sent } = fake();
    expect(press(controller, statement, read, 'EXPLAIN')).toEqual({});
    expect(sent).toEqual([{ statement: `EXPLAIN ${statement}`, mode: 'auto', params: params() }]);
    expect(controller.get().entries[0]?.statement).toBe(`EXPLAIN ${statement}`);
  });

  it('asks before a profile as before one that was typed, and then sends the same', () => {
    const { controller, sent } = fake();
    const { asked } = press(controller, statement, read, 'PROFILE');
    expect([asked?.statement, sent]).toEqual([`PROFILE ${statement}`, []]);
    asked?.run();
    expect(sent).toEqual([{ statement: `PROFILE ${statement}`, mode: 'auto', params: params() }]);
  });

  it.each(['EXPLAIN', 'PROFILE'] as const)('sends %s at once in read mode, as a read', (prefix) => {
    const { controller, sent } = fake();
    controller.setReadOnly(true);
    expect(press(controller, statement, read, prefix)).toEqual({});
    expect(sent).toEqual([{ statement: `${prefix} ${statement}`, mode: 'read', params: params() }]);
  });

  it('puts no word before one that is there', () => {
    const { controller, sent } = fake();
    press(controller, ' explain RETURN 1', read, 'EXPLAIN');
    const { asked } = press(controller, 'profile RETURN 1', read, 'PROFILE');
    asked?.run();
    expect(sent.map((each) => each.statement)).toEqual([' explain RETURN 1', 'profile RETURN 1']);
  });

  it('asks nothing where a profile is explained, which the server refuses', () => {
    const { controller, sent } = fake();
    expect(press(controller, 'PROFILE CREATE ()', read, 'EXPLAIN')).toEqual({});
    expect(sent.map((each) => each.statement)).toEqual(['EXPLAIN PROFILE CREATE ()']);
  });
});

describe('a press that is taken', () => {
  it.each([
    ['that asks first', 'PROFILE a', () => ({})],
    ['with a parameter at fault', 'a', () => ({ problem: 'Row 1.' })],
  ])('leaves no earlier refusal standing: %s', (_, statement, read) => {
    const { controller, sent, refuse } = fake();
    refuse(new WireError('invalid-member'));
    press(controller, 'a', () => ({}));
    expect(controller.get().refused).toMatch(/^Not sent:/);
    refuse();
    press(controller, statement, read);
    expect([controller.get().refused, sent]).toEqual(['', []]);
  });
});

describe('a server found to speak another version', () => {
  it('is said, and nothing more is sent or read for sending', () => {
    const { controller, sent } = fake();
    let published = 0;
    controller.subscribe(() => published++);
    controller.outdate();
    expect([controller.get().stale, published]).toEqual([true, 1]);
    const read = vi.fn(() => ({}));
    expect(press(controller, 'a', read)).toEqual({});
    controller.run('a');
    expect([sent.length, read.mock.calls.length]).toEqual([0, 0]);
  });
});

describe('the places left for later controls', () => {
  const nothing = () => {};

  const actions = (busy: boolean) =>
    renderToStaticMarkup(
      createElement(Editor, {
        onReady: nothing,
        onLong: nothing,
        onRun: nothing,
        busy,
        stale: false,
        readOnly: false,
        onReadOnly: nothing,
        limitMs: 20_000,
        onLimit: nothing,
        handle: { current: null },
      }),
    );

  it('are after Run, Explain and Profile, which take no press when Run takes none', () => {
    for (const busy of [false, true]) {
      const all = [...actions(busy).matchAll(/<button[^>]*>.*?<\/button>/g)].map(([tag]) => tag);
      const buttons = all.filter((button) => !button.includes('role="switch"'));
      // Without the picture and the hint of the shortcut, which are no part of the name.
      const name = (button: string) =>
        button.replace(/<(svg|span)\b.*?<\/\1>/g, '').replace(/<[^>]*>/g, '');
      expect(buttons.map(name)).toEqual(['Run', 'Explain', 'Profile']);
      for (const button of buttons) {
        expect(button).toContain(`aria-disabled="${busy}"`);
        expect(button.includes('aria-describedby="busy"')).toBe(busy);
        // One main action.
        expect(button.includes('class="btn run"')).toBe(name(button) === 'Run');
      }
    }
  });

  it('are in the actions of the editor, for the parameters and for saving', () => {
    const drawn = actions(false);
    expect(drawn).toContain('[params][save &quot;&quot;]<p id="busy"');
  });

  it('are on an ended card, before the offer of Read-only, and not on a running one', () => {
    const { controller } = fake();
    const card = (entry: Entry) =>
      renderToStaticMarkup(
        createElement(Card, {
          entry,
          offers: true,
          onReadOnly: nothing,
          onStop: nothing,
          onClose: nothing,
          onPut: nothing,
          controller,
        }),
      );
    const running = { id: 7, statement: 'a' };
    const end = { mark: 'Saved' as const, said: [], suggest: true as const };
    expect(card({ ...running, end })).toMatch(
      /\[download 7\].*\[pin 7 object\].*>Turn on Read-only</,
    );
    expect(card(running)).not.toMatch(/download|pin 7/);
  });

  it('writes an inserted text at the cursor, as a step of its own', () => {
    let state = EditorState.create({
      doc: 'MATCH (n) RETURN n',
      selection: EditorSelection.cursor(8),
      extensions: [history()],
    });
    const dispatch = (next: { state: EditorState }) => {
      state = next.state;
    };
    // Typed just before, so that the two would else be undone as one.
    dispatch(state.update(state.replaceSelection(':'), { userEvent: 'input.type' }));
    dispatch(state.update(insertion(state, 'Person')));
    expect(state.doc.toString()).toBe('MATCH (n:Person) RETURN n');
    expect(state.selection.main.head).toBe(15);
    undo({ state, dispatch });
    expect(state.doc.toString()).toBe('MATCH (n:) RETURN n');
  });
});

describe('the page around its cards', () => {
  const page = (state: SchemaRead['state']) => {
    held.schema = { state };
    return renderToStaticMarkup(createElement(App, { controller: fake().controller }));
  };
  const FAILED = 'The schema could not be loaded. Completion is off.';

  it('says under the editor that the schema could not be loaded, and only then', () => {
    expect(page('failed')).toContain(`<p class="notice" role="status">${FAILED}</p></section>`);
    expect(page('unread')).not.toContain(FAILED);
    expect(page('read')).not.toContain(FAILED);
  });

  it('has the place of the download dialog outside the feed', () => {
    expect(page('unread')).toContain('</main>[dialog]<dialog');
  });

  it('takes the highest number for the newest, wherever in the feed it is', () => {
    expect(newestOf([{ id: 3 }, { id: 10 }, { id: 9 }])).toEqual({ newest: 10, at: 1 });
    expect(newestOf([])).toEqual({ newest: 0, at: -1 });
  });

  it('brings the newest card into sight, wherever in the feed it is', () => {
    const shown: number[] = [];
    const cards = [0, 1, 2].map((at) => ({ scrollIntoView: () => shown.push(at) }));
    const feed = { scrollTop: 40, querySelectorAll: () => cards };
    bring(feed as unknown as HTMLElement, 2);
    expect([shown, feed.scrollTop]).toEqual([[2], 40]);
    // The first: the top of the feed, with what is said above it.
    bring(feed as unknown as HTMLElement, 0);
    expect([shown, feed.scrollTop]).toEqual([[2], 0]);
  });
});

describe('pinned results', () => {
  const MIB = CAP / 150;
  const NO_SIXTH = 'Not pinned: 5 results are pinned, the most this page allows. Unpin one first.';
  const NO_PIN =
    'Not pinned: pinned results must leave room within 150 MiB of streamed result data for the next run and each running one. Unpin a result, or wait for a run to end.';
  const NO_ROOM =
    'Not sent: the pinned results leave no room for this run within 150 MiB of streamed result data. Unpin a result, or wait for a run to end.';

  function page() {
    const made = fake();
    const { controller, sinks, sent, end } = made;
    /** Sends a run, which stays running, with so many streamed bytes. Gives its number. */
    const start = (bytes?: number) => {
      controller.run('a');
      const n = sent.length;
      if (bytes !== undefined) {
        sinks[n - 1]?.header(['a'], 0);
        sinks[n - 1]?.rows([[null]], [bytes]);
      }
      return n;
    };
    /** A run that has ended and given up its place. */
    const ended = async (bytes?: number) => {
      const n = start(bytes);
      await end(n);
      return n;
    };
    const many = async (count: number) => {
      for (let n = 0; n < count; n++) await ended();
    };
    const ids = () => controller.get().entries.map(({ id }) => id);
    const pinned = () => controller.get().entries.flatMap((each) => (each.pinned ? each.id : []));
    return { ...made, start, ended, many, ids, pinned };
  }

  it(`are at most ${PINS}: one more is refused, until one is released`, async () => {
    const { controller, many, pinned } = page();
    await many(PINS + 1);
    for (let id = 1; id <= PINS; id++) controller.pin(id);
    controller.pin(PINS + 1);
    expect(pinned()).toEqual([5, 4, 3, 2, 1]);
    expect(controller.get().pinRefused).toEqual({ id: 6, said: NO_SIXTH });
    controller.unpin(2);
    expect(controller.get().pinRefused).toBeUndefined();
    controller.pin(6);
    expect(pinned()).toEqual([6, 5, 4, 3, 1]);
  });

  it('are only results that have ended and are there', async () => {
    const { controller, ended, start } = page();
    await ended();
    start();
    const before = controller.get();
    controller.pin(2);
    controller.pin(9);
    controller.unpin(1);
    controller.unpin(9);
    expect(controller.get()).toBe(before);
    controller.pin(1);
    const pinned = controller.get();
    controller.pin(1);
    expect(controller.get()).toBe(pinned);
  });

  // With so many running, the pinned results may hold this much.
  it.each([
    [0, 100],
    [1, 50],
    [2, 0],
  ])('are taken, with %i running, up to %i MiB and not a byte more', async (running, most) => {
    for (const over of [0, 1]) {
      const { controller, ended, start, pinned } = page();
      const half = (most / 2) * MIB;
      await ended(half);
      await ended(most * MIB - half + over);
      controller.pin(1);
      for (let n = 0; n < running; n++) start();
      controller.pin(2);
      expect(pinned()).toEqual(over ? [1] : [2, 1]);
      expect(controller.get().pinRefused).toEqual(over ? { id: 2, said: NO_PIN } : undefined);
    }
  });

  it('are not taken while three run, though the result holds nothing', async () => {
    const { controller, ended, start, pinned } = page();
    await ended();
    for (let n = 0; n < 3; n++) start();
    controller.pin(1);
    expect([pinned(), controller.get().pinRefused?.said]).toEqual([[], NO_PIN]);
  });

  it.each([
    [0, 100],
    [1, 50],
    [2, 0],
  ])('let a run go, with %i running, up to %i MiB of them', async (running, most) => {
    for (const over of [0, 1]) {
      // With none running, more than the most cannot be pinned.
      if (over && running === 0) continue;
      const { controller, ended, start, sent } = page();
      await ended(most * MIB + over);
      controller.pin(1);
      for (let n = 0; n < running; n++) start();
      expect(sent).toHaveLength(1 + running);
      controller.setLimit(60_000);
      start();
      expect(sent).toHaveLength(over ? 1 + running : 2 + running);
      expect(controller.get().refused).toBe(over ? NO_ROOM : '');
      // A run that was not sent has not used the limit, or a number.
      expect(controller.get().limitMs).toBe(over ? 60_000 : 20_000);
      expect(controller.get().entries).toHaveLength(over ? 1 + running : 2 + running);
    }
  });

  it('count a run that is stopping as running', async () => {
    const { controller, ended, start, sent } = page();
    await ended(51 * MIB);
    controller.pin(1);
    controller.stop(start());
    start();
    expect([sent.length, controller.get().refused]).toEqual([2, NO_ROOM]);
  });

  it('are kept beside the ten others', async () => {
    const { controller, many, ids, pinned } = page();
    await many(PINS);
    for (let id = 1; id <= PINS; id++) controller.pin(id);
    await many(KEPT);
    expect(ids()).toHaveLength(KEPT + PINS);
    expect(controller.get().removed).toBe('');
    await many(1);
    expect(ids()).toEqual([5, 4, 3, 2, 1, 16, 15, 14, 13, 12, 11, 10, 9, 8, 7]);
    expect(pinned()).toEqual([5, 4, 3, 2, 1]);
    expect(controller.get().removed).toBe(
      'The oldest result that is not pinned was removed. This page keeps 10, and the pinned ones.',
    );
  });

  it('are not let go for their bytes: the next oldest goes', async () => {
    const { controller, ended, start, sinks, ids } = page();
    await ended(50 * MIB);
    await ended(50 * MIB);
    controller.pin(1);
    const n = start(50 * MIB);
    expect(ids()).toEqual([1, 3, 2]);
    sinks[n - 1]?.rows([[null]], [1]);
    expect(ids()).toEqual([1, 3]);
    // Past the client's bound, which it does not pass: the pinned one stays even so.
    sinks[n - 1]?.rows([[null]], [100 * MIB]);
    expect(ids()).toEqual([1, 3]);
  });

  it('are listed first, and go back to their place by number once released', async () => {
    const { controller, many, ids } = page();
    await many(4);
    controller.pin(1);
    controller.pin(3);
    expect(ids()).toEqual([3, 1, 4, 2]);
    await many(1);
    expect(ids()).toEqual([3, 1, 5, 4, 2]);
    controller.unpin(3);
    expect(ids()).toEqual([1, 5, 4, 3, 2]);
    expect(controller.get().entries[3]).not.toHaveProperty('pinned');
  });

  it('once released drop nothing until the next run, which drops all that is over', async () => {
    const { controller, many, ids } = page();
    await many(1);
    controller.pin(1);
    await many(KEPT);
    controller.unpin(1);
    expect(ids()).toHaveLength(KEPT + 1);
    expect(controller.get().removed).toBe('');
    await many(1);
    expect(ids()).toEqual([12, 11, 10, 9, 8, 7, 6, 5, 4, 3]);
    expect(controller.get().removed).toBe(
      'The oldest results that are not pinned were removed. This page keeps 10, and the pinned ones.',
    );
  });

  it('that are closed give up their pin and their bytes', async () => {
    const { controller, many, pinned } = page();
    await many(PINS + 1);
    for (let id = 1; id <= PINS; id++) controller.pin(id);
    controller.close(1);
    controller.pin(6);
    expect(pinned()).toEqual([6, 5, 4, 3, 2]);
  });

  it.each(['close', 'unpin'] as const)(
    'no longer have a run refused for them after %s',
    async (release) => {
      const { controller, ended, start, sent } = page();
      await ended(100 * MIB);
      controller.pin(1);
      start();
      start();
      expect([sent.length, controller.get().refused]).toEqual([2, NO_ROOM]);
      controller[release](1);
      expect(controller.get().refused).toBe('');
      start();
      expect(sent).toHaveLength(3);
    },
  );

  it('no longer have a run refused for them after a run has ended', async () => {
    const { controller, ended, start, end } = page();
    await ended(100 * MIB);
    controller.pin(1);
    const first = start();
    start();
    expect(controller.get().refused).toBe(NO_ROOM);
    await end(first);
    expect(controller.get().refused).toBe('');
  });

  it('say no more why a pin was refused once a run has ended or been sent', async () => {
    const { controller, ended, start, end } = page();
    await ended();
    const running = [start(), start(), start()];
    controller.pin(1);
    expect(controller.get().pinRefused).toBeDefined();
    await end(running[0]);
    expect(controller.get().pinRefused).toBeUndefined();
    start();
    controller.pin(1);
    expect(controller.get().pinRefused).toBeDefined();
    await end(running[1]);
    controller.pin(1);
    start();
    expect(controller.get().pinRefused).toBeUndefined();
  });

  it('leave the history listing each statement once, in the order of its run', async () => {
    const { controller, give, release } = page();
    past.clear();
    const stop = past.watch(controller);
    for (const statement of ['one', 'two', 'three']) {
      controller.run(statement);
      await give({ kind: 'failure', failure: 'network' } as RunResult);
      await release();
      if (statement === 'two') controller.pin(1);
    }
    expect(past.get().entries.map(({ statement }) => statement)).toEqual(['one', 'two', 'three']);
    stop();
  });
});
