import { type createClient, RunRefused, type RunResult } from '@grax/client';
import { WireError } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { createController, KEPT } from '../src/state/controller.ts';

type Start = ReturnType<typeof createClient>['start'];

/** A client whose runs end, and are released, when the test says. */
function fake() {
  const sent: Parameters<Start>[0][] = [];
  const ends: ((result: RunResult) => void)[] = [];
  const releases: (() => void)[] = [];
  /** By the number of the run, what was asked of it. */
  const asked: string[] = [];
  let thrown: Error | undefined;
  const controller = createController({
    start(input) {
      if (thrown) throw thrown;
      sent.push(input);
      const run = sent.length;
      const done = new Promise<RunResult>((resolve) => ends.push(resolve));
      const released = new Promise<object>((resolve) => releases.push(() => resolve({})));
      const stop = () => asked.push(`stop ${run}`);
      const close = () => asked.push(`close ${run}`);
      return { done, released, stop, close } as unknown as ReturnType<Start>;
    },
  });
  /** Ends a run, the newest if none is named, and keeps its place. */
  const give = async (result: RunResult, run = sent.length) => {
    ends[run - 1]?.(result);
    await Promise.resolve();
  };
  const answer = (run = sent.length) => {
    const result = { kind: 'failure', failure: 'network', status: null, state: 'unknown' };
    return give(result as RunResult, run);
  };
  const release = async (run = sent.length) => {
    releases[run - 1]?.();
    await Promise.resolve();
  };
  const end = async (run = sent.length) => {
    await answer(run);
    await release(run);
  };
  const refuse = (error?: Error) => {
    thrown = error;
  };
  return { controller, sent, asked, give, answer, release, end, refuse };
}

describe('the controller', () => {
  it('sends the statement as it is, once, outside read mode, with no deadline of its own', () => {
    const { controller, sent } = fake();
    controller.run('  RETURN 1 \n');
    expect(sent).toEqual([{ statement: '  RETURN 1 \n', mode: 'auto' }]);
    expect(controller.get()).toMatchObject({ full: false, entries: [{ id: 1 }] });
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
    expect(removed).toBe('The oldest result was removed. This page keeps 10.');
  });

  it.each([
    [new RunRefused(), /Three runs still take up the places/],
    [new WireError('invalid-member'), /^Not sent: /],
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

  it('passes on what it does not know', () => {
    const { controller, refuse } = fake();
    refuse(new TypeError('no'));
    expect(() => controller.run('a')).toThrow('no');
  });
});
