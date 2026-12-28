import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Mark } from '../src/format/words.ts';
import type { Entry } from '../src/state/controller.ts';

/** A schema document of these labels, as the server writes it. */
const document = (labels: string[], version = 3) =>
  JSON.stringify({
    format_version: version,
    labels,
    relationship_types: ['KNOWS'],
    property_keys: ['age'],
  });

/** Every read asked for, each answered when the case says. */
let reads: { path: string; signal: AbortSignal; answer: (response: Response) => void }[] = [];
const answer = (at: number, body: string, status = 200) =>
  reads[at]?.answer(new Response(body, { status }));
/** Lets all that follows an answer be done. */
const quiet = () => new Promise((done) => setTimeout(done, 20));

beforeEach(() => {
  reads = [];
  vi.resetModules();
  vi.stubGlobal(
    'fetch',
    (path: string, { signal }: { signal: AbortSignal }) =>
      new Promise<Response>((done) => reads.push({ path, signal, answer: done })),
  );
});
afterEach(() => vi.unstubAllGlobals());

/** A store of its own for each case, and the page's runs as the case states them. */
async function store() {
  const schema = await import('../src/state/schema.ts');
  let entries: Entry[] = [];
  let stale = false;
  const listeners = new Set<() => void>();
  const publish = () => {
    for (const listener of listeners) listener();
  };
  const outdate = vi.fn(() => {
    stale = true;
    publish();
  });
  const heard = vi.fn();
  schema.subscribe(heard);
  const controller = {
    get: () =>
      ({ entries, stale }) as unknown as ReturnType<Parameters<typeof schema.watch>[0]['get']>,
    subscribe: (listener: () => void) => {
      listeners.add(listener);
      return () => void listeners.delete(listener);
    },
    outdate,
  };
  /** Publishes results with these numbers and marks; no mark is a running one. */
  const runs = (...results: [number, Exclude<Mark, 'Running'>?, Partial<Entry>?][]) => {
    entries = results.map(([id, mark, more]) => ({
      id,
      statement: '',
      ...more,
      ...(mark && { end: { mark, said: [] } }),
    }));
    publish();
  };
  return { schema, controller, runs, outdate, heard };
}

const EMPTY = { labels: [], relationshipTypes: [], propertyKeys: [] };
const read = (...labels: string[]) => ({
  state: 'read',
  labels,
  relationshipTypes: ['KNOWS'],
  propertyKeys: ['age'],
});

describe('schema', () => {
  it('is unread before it is watched: nothing asked, no name, and the same object', async () => {
    const { schema } = await store();
    expect(schema.get()).toEqual({ state: 'unread' });
    expect(schema.get()).toBe(schema.get());
    expect(schema.names()).toEqual(EMPTY);
    expect(reads).toEqual([]);
  });

  it('reads once when watched, and publishes the names', async () => {
    const { schema, controller, heard } = await store();
    schema.watch(controller);
    expect(reads.map(({ path }) => path)).toEqual(['/schema']);
    answer(0, document(['Person']));
    await vi.waitFor(() => expect(schema.get()).toEqual(read('Person')));
    expect(schema.get()).toBe(schema.get());
    expect(schema.names()).toMatchObject({ labels: ['Person'], propertyKeys: ['age'] });
    expect(heard).toHaveBeenCalledTimes(1);
  });

  it('says that a read failed, and offers no name of an earlier one', async () => {
    const { schema, controller, heard, outdate } = await store();
    schema.watch(controller);
    answer(0, document(['Person']));
    await vi.waitFor(() => expect(schema.get().state).toBe('read'));
    schema.reload();
    // What there is stays while it is asked again.
    expect(schema.get()).toEqual(read('Person'));
    answer(1, '', 503);
    await vi.waitFor(() => expect(schema.get()).toEqual({ state: 'failed' }));
    // It does not ask again by itself.
    await quiet();
    expect(reads).toHaveLength(2);
    expect(schema.names()).toEqual(EMPTY);
    expect(heard).toHaveBeenCalledTimes(2);
    expect(outdate).not.toHaveBeenCalled();
  });

  it('says how each read ended, and publishes nothing for an equal answer', async () => {
    const { schema, controller, heard } = await store();
    schema.watch(controller);
    answer(0, document(['Person']));
    await vi.waitFor(() => expect(schema.get().state).toBe('read'));
    const first = schema.get();
    const equal = schema.reload();
    answer(1, document(['Person']));
    expect(await equal).toBe('same');
    expect(schema.get()).toBe(first);
    expect(heard).toHaveBeenCalledTimes(1);
    const more = schema.reload();
    answer(2, document(['Person', 'Movie']));
    expect(await more).toBe('changed');
    expect(schema.get()).toEqual(read('Person', 'Movie'));
    const failed = schema.reload();
    answer(3, '', 503);
    expect(await failed).toBe('failed');
    const again = schema.reload();
    answer(4, '', 503);
    expect(await again).toBe('failed');
    expect(heard).toHaveBeenCalledTimes(3);
  });

  it.each([
    ['one label', ['Other'], ['KNOWS'], ['age']],
    ['one relationship type', ['Person'], ['LIKES'], ['age']],
    ['one property key', ['Person'], ['KNOWS'], ['name']],
  ])('takes %s of another name for a change', async (_, labels, types, keys) => {
    const { schema, controller } = await store();
    schema.watch(controller);
    answer(0, document(['Person']));
    await vi.waitFor(() => expect(schema.get().state).toBe('read'));
    const next = schema.reload();
    answer(
      1,
      JSON.stringify({
        format_version: 3,
        labels,
        relationship_types: types,
        property_keys: keys,
      }),
    );
    expect(await next).toBe('changed');
  });

  it('has nothing to say of a read given up, of another version, or not asked', async () => {
    const { schema, controller } = await store();
    schema.watch(controller);
    const given = schema.reload();
    const newer = schema.reload();
    answer(1, '', 503);
    answer(2, document(['Person'], 4));
    expect(await given).toBe('none');
    expect(await newer).toBe('none');
    expect(await schema.reload()).toBe('none');
    expect(reads).toHaveLength(3);
  });

  it('tells the page of another wire version, and calls that no failure', async () => {
    const { schema, controller, outdate } = await store();
    schema.watch(controller);
    answer(0, document(['Person'], 4));
    await vi.waitFor(() => expect(outdate).toHaveBeenCalledTimes(1));
    await quiet();
    expect(reads).toHaveLength(1);
    expect(schema.get()).toEqual({ state: 'unread' });
  });

  it.each(['Saved', 'Saved, no details'] as const)(
    'reads again once after a run that ends %s',
    async (mark) => {
      const { schema, controller, runs } = await store();
      schema.watch(controller);
      runs([1]);
      expect(reads).toHaveLength(1);
      runs([1, mark]);
      expect(reads).toHaveLength(2);
      // The same result, published again, and beside another.
      runs([1, mark]);
      runs([2], [1, mark]);
      expect(reads).toHaveLength(2);
      runs([2, mark], [1, mark]);
      expect(reads).toHaveLength(3);
    },
  );

  it.each([
    'Complete',
    'Cut',
    'Stopped',
    'Time limit reached',
    'Failed',
    'Ended early',
    'Outcome unknown',
  ] as const)('does not read again after a run that ends %s', async (mark) => {
    const { schema, controller, runs } = await store();
    schema.watch(controller);
    runs([1, mark]);
    expect(reads).toHaveLength(1);
  });

  it.each([
    'Complete',
    'Cut',
    'Stopped',
    'Time limit reached',
    'Failed',
    'Ended early',
    'Outcome unknown',
  ] as const)('reads again once after a PROFILE that may write and ends %s', async (mark) => {
    const { schema, controller, runs } = await store();
    schema.watch(controller);
    const profile = { statement: ' profile CREATE (:A)' };
    runs([1, undefined, profile]);
    expect(reads).toHaveLength(1);
    runs([1, mark, profile]);
    runs([1, mark, profile]);
    expect(reads).toHaveLength(2);
  });

  it.each<[string, Partial<Entry>]>([
    ['a read-only PROFILE', { statement: 'PROFILE CREATE (:A)', readOnly: true }],
    ['an EXPLAIN', { statement: 'EXPLAIN CREATE (:A)' }],
  ])('does not read again after %s', async (_, more) => {
    const { schema, controller, runs } = await store();
    schema.watch(controller);
    runs([1, 'Complete', more]);
    runs([2, 'Outcome unknown', more]);
    expect(reads).toHaveLength(1);
  });

  it('reads once for two runs that end in one publication', async () => {
    const { schema, controller, runs } = await store();
    schema.watch(controller);
    runs([2, 'Saved'], [1, 'Saved']);
    expect(reads).toHaveLength(2);
  });

  it.each([
    ['a whole schema', document(['Old']), 200],
    ['a failure', '', 503],
    ['another wire version', document(['Old'], 4), 200],
  ])('ignores %s that answers an older request', async (_, body, status) => {
    const { schema, controller, outdate } = await store();
    schema.watch(controller);
    schema.reload();
    expect(reads.map(({ signal }) => signal.aborted)).toEqual([true, false]);
    answer(1, document(['New']));
    await vi.waitFor(() => expect(schema.get()).toEqual(read('New')));
    const newest = schema.get();
    answer(0, body, status);
    await quiet();
    expect(schema.get()).toBe(newest);
    expect(outdate).not.toHaveBeenCalled();
  });

  it('follows no run once it is told to stop, and gives up the read', async () => {
    const { schema, controller, runs } = await store();
    const stop = schema.watch(controller);
    stop();
    runs([1, 'Saved']);
    expect(reads.map(({ signal }) => signal.aborted)).toEqual([true]);
  });

  it('tells its listeners once that the page is stale', async () => {
    const { schema, controller, runs, heard } = await store();
    schema.watch(controller);
    expect(schema.isStale()).toBe(false);
    answer(0, document(['Person'], 4));
    await vi.waitFor(() => expect(schema.isStale()).toBe(true));
    // Published again, stale as before.
    runs([1]);
    expect(heard).toHaveBeenCalledTimes(1);
  });

  it('asks nothing when told to once the page is stale', async () => {
    const { schema, controller } = await store();
    schema.watch(controller);
    controller.outdate();
    schema.reload();
    expect(reads.map(({ signal }) => signal.aborted)).toEqual([false]);
  });

  it('asks nothing after a run that ends Saved on a stale page', async () => {
    const { schema, controller, runs } = await store();
    schema.watch(controller);
    controller.outdate();
    runs([1, 'Saved']);
    expect(reads).toHaveLength(1);
  });
});
