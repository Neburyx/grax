import { type createClient, RunRefused, type RunResult } from '@grax/client';
import { WireError } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { createController, KEPT } from '../src/state/controller.ts';

type Start = ReturnType<typeof createClient>['start'];

/** A client whose runs end when the test says. */
function fake() {
  const sent: Parameters<Start>[0][] = [];
  const ends: ((result: RunResult) => void)[] = [];
  let thrown: Error | undefined;
  const controller = createController({
    start(input) {
      if (thrown) throw thrown;
      sent.push(input);
      const done = new Promise<RunResult>((resolve) => ends.push(resolve));
      return { done } as ReturnType<Start>;
    },
  });
  const end = async () => {
    const result = { kind: 'failure', failure: 'network', status: null, state: 'unknown' };
    ends.at(-1)?.(result as RunResult);
    await Promise.resolve();
  };
  const refuse = (error?: Error) => {
    thrown = error;
  };
  return { controller, sent, end, refuse };
}

describe('the controller', () => {
  it('sends the statement as it is, once, outside read mode, with no deadline of its own', () => {
    const { controller, sent } = fake();
    controller.run('  RETURN 1 \n');
    expect(sent).toEqual([{ statement: '  RETURN 1 \n', mode: 'auto' }]);
    expect(controller.get()).toMatchObject({ running: true, entries: [{ id: 1 }] });
  });

  it('sends nothing more while one is running, however often it is asked', async () => {
    const { controller, sent, end } = fake();
    for (const statement of ['CREATE (:A)', 'CREATE (:A)', 'CREATE (:B)'])
      controller.run(statement);
    expect(sent).toHaveLength(1);
    await end();
    expect(controller.get().running).toBe(false);
    controller.run('CREATE (:B)');
    expect(sent).toHaveLength(2);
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
    expect([published, empty.entries.length]).toEqual([4, 0]);
    expect(after).not.toBe(running);
    expect(after.entries[1]).toBe(running.entries[1]);
    expect(after.entries[0]).not.toBe(running.entries[0]);
    expect(after.entries.map(({ statement }) => statement)).toEqual(['b', 'a']);
    expect(after.entries[0]?.end?.mark).toBe('Outcome unknown');
    stop();
    controller.run('c');
    expect(published).toBe(4);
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
    expect(controller.get()).toMatchObject({ entries: [], running: false });
    expect(controller.get().refused).toMatch(words);
    refuse();
    controller.run('a');
    expect(controller.get().refused).toBe('');
  });

  it('passes on what it does not know', () => {
    const { controller, refuse } = fake();
    refuse(new TypeError('no'));
    expect(() => controller.run('a')).toThrow('no');
  });
});
