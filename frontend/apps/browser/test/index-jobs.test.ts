import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { list, settle } from './admin-server.ts';
import {
  accepted,
  committed,
  give,
  hold,
  indexJob,
  type Request,
  refusal,
  stores,
} from './index-server.ts';

let sent: Request[] = [];
beforeEach(() => {
  sent = hold();
});
afterEach(() => vi.unstubAllGlobals());

const changes = () => sent.filter((each) => !each.what.startsWith('GET'));
const gets = () => sent.filter((each) => each.what.startsWith('GET /index-jobs/'));
const lists = () => sent.filter((each) => each.what === 'GET /indexes');

/** The stores, and how often the list was said to have changed. */
async function page() {
  const all = await stores();
  const changed = vi.fn();
  all.link.onListChanged(changed);
  return { ...all, changed };
}
type Page = Awaited<ReturnType<typeof page>>;

/** One create of `:Person(name)`, answered as said, to its end. */
async function create({ jobs }: Page, reply: (to?: Request) => void) {
  const done = jobs.create('Person', 'name');
  reply(changes().at(-1));
  await done;
}
const taken = (job: number) => (to?: Request) => give(to, accepted(job, 'building'));
/** One read of the running jobs, answered in order. */
async function follow({ jobs }: Page, ...replies: ((to?: Request) => void)[]) {
  const before = gets().length;
  const done = jobs.readJobs();
  for (const [at, reply] of replies.entries()) reply(gets()[before + at]);
  return done;
}
const said = (response: () => Response) => (to?: Request) => give(to, response());

describe('a create', () => {
  it('is sent once while it is on its way, and never again', async () => {
    const { jobs } = await page();
    const done = jobs.create('Person', 'name');
    void jobs.create('Person', 'name');
    void jobs.create('City', 'name');
    expect(changes().map(({ what }) => what)).toEqual(['POST /indexes']);
    changes()[0]?.lose();
    await done;
    await settle();
    expect(sent).toHaveLength(1);
  });

  it.each([
    ['accepted', taken(1), 'building', 1],
    ['committed', said(committed), 'untracked', undefined],
  ])('that was %s is a job, and tells the list once', async (_, reply, state, id) => {
    const all = await page();
    await create(all, reply);
    expect(all.jobs.get()).toMatchObject({
      jobs: [{ kind: 'create', state, id }],
      notes: [],
      sending: undefined,
    });
    expect(all.changed).toHaveBeenCalledTimes(1);
  });

  it.each([
    ['refused', said(() => refusal('INDEX_ALREADY_EXISTS', 409)), 'INDEX_ALREADY_EXISTS'],
    ['unknown', (to?: Request) => to?.lose(), undefined],
  ])(
    'answered as %s is a note and no job, told by the list, never as failed',
    async (_, reply, code) => {
      const all = await page();
      all.admin.clock.register(all.indexes.read, 1_000_000);
      give(lists()[0], list());
      await settle();
      await create(all, reply);
      expect(all.jobs.get()).toMatchObject({ jobs: [], notes: [{ code, held: undefined }] });
      expect(all.jobs.get().said).toBe('');

      lists()[1]?.lose();
      await settle();
      expect(all.jobs.get().notes[0]?.held).toBe('unread');
      expect(all.jobs.get().said).toContain('could not be read');

      all.admin.clock.refresh();
      give(lists()[2], list(['Person', 1, 1, 'building']));
      await settle();
      expect(all.jobs.get().notes[0]?.held).toBe('building');
      expect(all.jobs.get().said).toContain('It is in the list, building.');
      expect(all.jobs.get().said).not.toMatch(/failed/i);
      expect(changes()).toHaveLength(1);
    },
  );
});

describe('a job', () => {
  it('is followed to its end, which is told once, and then read no more', async () => {
    const all = await page();
    await create(all, taken(1));
    await follow(
      all,
      said(() => indexJob({ id: 1, state: 'building', progress: '9007199254740993' })),
    );
    expect(all.jobs.get().jobs[0]?.progress).toBe(9_007_199_254_740_993n);
    // Progress is not announced.
    expect(all.jobs.get().said).toBe('Create :Person(name): started.');
    await follow(
      all,
      said(() => indexJob({ id: 1, state: 'online' })),
    );
    expect(all.jobs.get().said).toBe('Create :Person(name): the index is online.');
    expect(all.changed).toHaveBeenCalledTimes(2);
    await all.jobs.readJobs();
    expect(gets()).toHaveLength(2);
    expect(changes()).toHaveLength(1);
  });

  it('of a drop that the list handed over is followed to "removed"', async () => {
    const all = await page();
    const done = all.indexes.drop({ label: 'Person', property: 'name', indexId: 1, generation: 1 });
    give(changes()[0], accepted(2, 'dropping'));
    await done;
    await follow(
      all,
      said(() => indexJob({ id: 2, kind: 'drop', state: 'removed' })),
    );
    expect(all.jobs.get().jobs).toMatchObject([{ kind: 'drop', state: 'removed' }]);
    expect(all.jobs.get().said).toBe('Drop :Person(name): the index is dropped.');
  });

  it.each([
    ['the server keeps no more', said(() => refusal('INDEX_JOB_NOT_FOUND', 404))],
    ['is now another’s', said(() => indexJob({ id: 1, state: 'failed', label: 'City' }))],
    ['is now of a drop', said(() => indexJob({ id: 1, state: 'removed', kind: 'drop' }))],
  ])('whose number %s is no longer known, and not failed', async (_, reply) => {
    const all = await page();
    await create(all, taken(1));
    await follow(all, reply);
    expect(all.jobs.get().jobs[0]?.state).toBe('gone');
    expect(all.jobs.get().said).toBe('Create :Person(name): the job is no longer known.');
    expect(all.jobs.get().jobs.filter(all.jobs.running)).toEqual([]);
  });

  it('that the change itself was answered as failed is read once for its reason', async () => {
    const all = await page();
    await create(
      all,
      said(() => accepted(1, 'failed')),
    );
    await follow(
      all,
      said(() => indexJob({ id: 1, state: 'failed', error: 'x'.repeat(300) })),
    );
    expect(all.jobs.get().jobs[0]?.error).toHaveLength(300);
    await all.jobs.readJobs();
    expect(gets()).toHaveLength(1);
  });
});
