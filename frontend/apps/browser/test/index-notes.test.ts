import { beforeEach, describe, expect, it, vi } from 'vitest';
import { capped, MAX_NOTES } from '../src/state/index-link.ts';
import { list, refused, serve, settle, taken } from './admin-server.ts';

async function page(answer: (request: string) => Response | Promise<Response>) {
  const sent = serve(answer);
  const { clock } = await import('../src/state/admin.ts');
  const indexes = await import('../src/state/indexes.ts');
  const jobs = await import('../src/state/index-jobs.ts');
  return { sent, clock, indexes, jobs };
}

beforeEach(() => vi.resetModules());

describe('the note of a create with no clear answer', () => {
  it('and the table say what one read of the list found', async () => {
    let found = list();
    const { sent, clock, indexes, jobs } = await page((request) =>
      request === 'GET /indexes' ? found.clone() : new Response('', { status: 502 }),
    );
    const stop = clock.register(indexes.read, 3_600_000);
    await settle();
    found = list(['Person']);
    sent.length = 0;
    await jobs.create('Person', 'name');
    await settle();
    expect(sent).toEqual(['POST /indexes', 'GET /indexes']);
    expect(jobs.get().notes).toMatchObject([{ label: 'Person', held: 'online' }]);
    expect(jobs.get().said).toContain('It is in the list, online.');
    stop();
  });

  it('takes nothing from a read asked for before the answer', async () => {
    let answer: (response: Response) => void = () => {};
    const { indexes, jobs } = await page((request) =>
      request === 'GET /indexes'
        ? new Promise((done) => {
            answer = done;
          })
        : new Response('', { status: 502 }),
    );
    const before = indexes.read();
    await jobs.create('Person', 'name');
    answer(list(['Person']));
    await before;
    expect(jobs.get().notes[0]?.held).toBeUndefined();
  });

  it('stays at another create, and goes once its index is taken', async () => {
    let next = () => new Response('', { status: 502 });
    const { jobs } = await page(() => next());
    await jobs.create('Person', 'name');
    next = () => refused();
    await jobs.create('City', 'name');
    expect(jobs.get().notes).toMatchObject([
      { label: 'City', code: 'INVALID_ARGUMENT' },
      { label: 'Person', code: undefined },
    ]);
    await jobs.create('Person', 'name');
    expect(jobs.get().notes).toMatchObject([{ label: 'Person', earlier: true }, { label: 'City' }]);
    next = () => taken(1);
    await jobs.create('Person', 'name');
    expect(jobs.get().notes.map((note) => note.label)).toEqual(['City']);
  });
});

describe('the notes kept', () => {
  const many = Array.from({ length: MAX_NOTES + 2 }, (_, at) => at);

  it('let the resolved go first, and count only the others', () => {
    const { kept, lost } = capped(many, (note) => note === 5);
    expect(kept).toHaveLength(MAX_NOTES);
    expect(kept).not.toContain(5);
    expect(lost).toBe(1);
  });

  it('never let go of one that is being sent', () => {
    const { kept } = capped(
      many,
      () => false,
      (note) => note > 1,
    );
    expect(kept).not.toContain(0);
    expect(kept).not.toContain(1);
    expect(kept).toContain(MAX_NOTES + 1);
  });
});
