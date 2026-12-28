import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { list, settle } from './admin-server.ts';
import { accepted, committed, give, hold, type Request, refusal, stores } from './index-server.ts';

let sent: Request[] = [];
beforeEach(() => {
  sent = hold();
});
afterEach(() => vi.unstubAllGlobals());

const changes = () => sent.filter((each) => !each.what.startsWith('GET'));
const reads = () => sent.filter((each) => each.what === 'GET /indexes');
const person = { label: 'Person', property: 'name', indexId: 1, generation: 1 };
const city = { label: 'City', property: 'name', indexId: 2, generation: 1 };
/** Of `person`, what its note says it is about. */
const named = { label: 'Person', property: 'name' };

/** The stores, with the list being read by the page's clock as when the Indexes page is open. */
async function page() {
  const all = await stores();
  all.admin.clock.register(all.indexes.read, 1_000_000);
  return all;
}

describe('a drop', () => {
  it('sends nothing where Read-only was turned on after the question', async () => {
    const { indexes, console } = await page();
    console.readOnly = true;
    await indexes.drop(person);
    expect(changes()).toEqual([]);
    expect(indexes.getDrops()).toEqual([{ ...named, state: 'held' }]);
  });

  it('is sent once, however often it is confirmed, and never again after a lost answer', async () => {
    const { indexes } = await page();
    const first = indexes.drop(person);
    void indexes.drop({ ...person });
    void indexes.drop(city);
    // One for each of the two indexes.
    expect(changes().map(({ what }) => what)).toEqual(['DELETE /indexes', 'DELETE /indexes']);
    changes()[0]?.lose();
    await first;
    await settle();
    expect(changes()).toHaveLength(2);
  });

  it.each([
    ['accepted', () => accepted(3, 'dropping')],
    ['committed', committed],
  ])('that was %s is handed over once, with no notice', async (kind, reply) => {
    const { indexes, link } = await page();
    const took = vi.fn();
    link.takeJobs(took);
    const done = indexes.drop(person);
    give(changes()[0], reply());
    await done;
    expect(took.mock.calls).toEqual([
      [{ kind: 'drop', ...named, answer: expect.objectContaining({ kind }) }],
    ]);
    expect(indexes.getDrops()).toEqual([]);
  });

  it.each([
    ['refused', 'refused', (one?: Request) => give(one, refusal('INDEX_NOT_FOUND', 404))],
    ['its connection lost', 'unknown', (one?: Request) => one?.lose()],
    ['with no document', 'unknown', (one?: Request) => give(one, new Response('no document'))],
  ])('answered, %s, is told only by a list asked for after the answer', async (_, state, reply) => {
    const { indexes } = await page();
    // A read asked for before the answer, and still on its way when it comes.
    const early = reads()[0];
    const done = indexes.drop(person);
    reply(changes()[0]);
    await done;
    const [note] = indexes.getDrops();
    expect(note?.state).toBe(state);
    const after = note && 'after' in note ? note.after : Number.NaN;
    const covers = () => {
      const list = indexes.get();
      return list.state !== 'unread' && list.read > after;
    };
    give(early, list(['Person']));
    await settle();
    expect(covers()).toBe(false);
    // The clock reads again by itself: nobody has to press Refresh.
    expect(reads()).toHaveLength(2);
    give(reads()[1], list());
    await settle();
    expect(covers()).toBe(true);
    expect(indexes.get()).toMatchObject({ state: 'read', indexes: [] });
    expect(changes()).toHaveLength(1);
  });

  it('takes no older list that ends after a newer one', async () => {
    const { indexes } = await page();
    void indexes.read();
    give(reads()[1], list());
    await settle();
    give(reads()[0], list(['Person']));
    await settle();
    expect(indexes.get()).toMatchObject({ state: 'read', read: 2, indexes: [] });
  });

  it('says that the list is not known where the read after the answer fails', async () => {
    const { indexes } = await page();
    give(reads()[0], list(['Person']));
    await settle();
    const done = indexes.drop(person);
    changes()[0]?.lose();
    await done;
    reads()[1]?.lose();
    await settle();
    expect(indexes.get()).toEqual({ state: 'failed', read: 2 });
  });

  it('answered in another wire version is unknown, outdates the page, and nothing more goes', async () => {
    const { indexes, console } = await page();
    const done = indexes.drop(person);
    give(changes()[0], refusal('UNSUPPORTED_VERSION', 400));
    await done;
    expect(indexes.getDrops()).toMatchObject([{ state: 'unknown' }]);
    expect(console.stale).toBe(true);
    const before = sent.length;
    await indexes.drop(city);
    await indexes.read();
    expect(sent).toHaveLength(before);
  });
});
