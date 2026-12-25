/**
 * The end states that no other spec shows against the real server: its own `cancelled` and
 * `deadline`, and a write whose answer breaks off.
 */
import { randomUUID } from 'node:crypto';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  decodeErrorResponse,
  decodeHealth,
  decodeRecord,
  decodeResponse,
  encodeCancelRequest,
} from '@grax/wire';
import { expect, type Page } from '@playwright/test';
import { HARNESS } from '../scripts/outputs.ts';
import { REPOSITORY } from '../scripts/repository.ts';
import { closing, type Own } from './closing.ts';
import { forwarder, OCCUPANTS, occupy } from './occupy.ts';
import { ended, rows, submit } from './page.ts';
import { loadPage, test } from './served.ts';
import { serverProgram, startServer } from './server.ts';
import { staticServer } from './static-server.ts';
import { storedOnce } from './stored.ts';

const BROKEN = /^request failed: .*\/query net::ERR_INCOMPLETE_CHUNKED_ENCODING$/;

let program: string;
test.beforeAll(() => {
  // The first build of the server takes minutes.
  test.setTimeout(1_800_000);
  program = serverProgram(REPOSITORY, join(REPOSITORY, 'target/frontend/cargo'));
});

/** Closes what the case has left open: one that runs out of time may never come to do it itself. */
let leftOpen = async () => {};
test.afterEach(() => leftOpen());
const cased = (body: Parameters<typeof closing>[0]) =>
  closing(body, (close) => {
    leftOpen = close;
  });

/**
 * One time limit for a group of steps, and no longer than one that it lies within: what is left, or
 * that it has passed.
 */
function group(ms: number, what: string, within?: () => number) {
  const by = performance.now() + ms;
  return () => {
    const left = Math.min(by - performance.now(), within?.() ?? ms);
    if (left <= 0) throw new Error(`not in time: ${what}`);
    return left;
  };
}

/** The reads that run, and those that wait for a place. */
async function reads(database: string) {
  const answer = await fetch(`${database}/health`, { signal: AbortSignal.timeout(2_000) });
  const { activeReads, readQueueDepth } = decodeHealth(await answer.text());
  return [activeReads, readQueueDepth];
}

const holds = (database: string, running: bigint, waiting: bigint, left: () => number) =>
  expect.poll(() => reads(database), { timeout: left() }).toEqual([running, waiting]);

/**
 * A server of this case's own with every place for a read taken, the page in front of it, and a
 * statement of the page that waits for a place.
 */
async function queued(own: Own, page: Page, mode: 'read' | 'auto', replace?: [string, string]) {
  const database = await startServer({ command: [program], parent: tmpdir() });
  own.later(() => database.stop());
  const between = forwarder(database.origin, { replace });
  own.later(async () => between.close());
  const served = await staticServer(HARNESS, await own.listen(between.listener));
  own.later(() => served.close());
  const front = { ...served, database: database.origin };
  // The browser writes nothing to the console for a 503 or a 504 that a worker is given.
  const asked = await loadPage(page, front);

  // The server ends an answer that nothing reads 30 s after it found it full: all that rests on the
  // occupants is over before that, from before the first of them is sent.
  const whole = group(28_000, 'the occupants are surely there');
  const full = group(15_000, 'every place is taken', whole);
  await holds(database.origin, 0n, 0n, full);
  const occupants = occupy(own, database.origin, AbortSignal.timeout(Math.ceil(full())));
  expect(await occupants.statuses).toEqual(Array(OCCUPANTS).fill(200));
  await holds(database.origin, 8n, 0n, full);

  // Under the 8 s that the shortest deadline here gives the statement.
  const seen = group(6_000, 'the statement waits', whole);
  expect(occupants.unread()).toEqual(Array(OCCUPANTS).fill(true));
  await submit(page, 'RETURN 1 AS v', mode);
  await holds(database.origin, 8n, 1n, seen);

  const handle = () => served.log.find(({ path }) => path === '/query')?.sent?.handle as string;
  return { database: database.origin, between, served, asked, occupants, handle, whole };
}

/**
 * The handle of a statement that has been answered can no longer be cancelled, though the server may
 * keep it; asked of the database directly, not through the page. A handle is retired only when its
 * statement holds no place.
 */
async function retired(database: string, handle: string, left: () => number) {
  const answer = await fetch(`${database}/query/cancel`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: encodeCancelRequest(handle),
    signal: AbortSignal.timeout(Math.ceil(left())),
  });
  expect(answer.status).toBe(400);
  expect(decodeErrorResponse(await answer.text()).code).toBe('INVALID_ARGUMENT');
}

/**
 * What both such cases end with: the statement holds no place and all eight are held still, so the
 * occupants hold them and have from the start; and the client takes a further run, which one that had shut down would not.
 */
async function over(page: Page, rig: Awaited<ReturnType<typeof queued>>, left: () => number) {
  await expect(page.locator('#outcome')).toHaveAttribute('data-released', '{}', {
    timeout: left(),
  });
  // Eight places held, none of them by the statement: an occupant that had lost its own could not
  // have it back, so the statement never had one.
  await retired(rig.database, rig.handle(), left);
  await holds(rig.database, 8n, 0n, left);
  expect(rig.occupants.unread()).toEqual(Array(OCCUPANTS).fill(true));
  // All of that was in time.
  left();
  rig.occupants.release();
  await holds(rig.database, 0n, 0n, group(15_000, 'the places are free'));
  await submit(page, 'RETURN 1 AS v', 'read');
  await ended(page, 'stream', 200, 'complete', 'complete');
}

/** The server's own answer: the one record of a stream that got no header. */
function answered(rig: Awaited<ReturnType<typeof queued>>, status: number) {
  const answer = rig.between.answer(rig.handle());
  expect(answer?.status).toBe(status);
  const [line = '', ...more] = (answer?.body ?? '').split('\n');
  expect(more).toEqual(['']);
  return decodeRecord(line);
}

test('a queued read that Stop cancels is stopped, in the words of the server', async ({ page }) => {
  test.setTimeout(120_000);
  await cased(async (own) => {
    const rig = await queued(own, page, 'read');
    const end = group(15_000, 'the statement ends', rig.whole);
    await page.getByRole('button', { name: 'Stop' }).click({ timeout: end() });
    const outcome = page.locator('#outcome');
    await expect(outcome).toHaveAttribute('data-state', /./, { timeout: end() });
    // The client's own words for giving up would be `stopped, any rows shown may not be all`.
    const words = 'ended early, no rows came: cancelled';
    await ended(page, 'terminal', 503, words, 'stopped', end);
    expect(answered(rig, 503)).toStrictEqual({
      kind: 'terminal',
      handle: rig.handle(),
      effectiveDeadline: { timeoutMs: 300_000n, clamped: false },
      body: { kind: 'reason', reason: 'cancelled', rowsReturned: 0n },
    });
    expect(await rows(page)).toEqual([]);
    const handle = rig.handle();
    await over(page, rig, end);
    await rig.asked('POST /query 503', 'POST /query/cancel', 'POST /query');
    const named = rig.served.log.flatMap(({ path, sent }) => (sent ? [[path, sent.handle]] : []));
    expect(named.slice(0, 2)).toEqual([
      ['/query', handle],
      ['/query/cancel', handle],
    ]);
  });
});

test('a queued statement past its deadline on the server says so', async ({ page }) => {
  test.setTimeout(120_000);
  await cased(async (own) => {
    // Sooner than the page can ask: a run that may write sends 20 s at least.
    const rig = await queued(own, page, 'auto', ['"timeout_ms":20000', '"timeout_ms":8000']);
    expect(rig.between.replaced()).toBe(1);
    const end = group(15_000, 'the statement ends', rig.whole);
    const outcome = page.locator('#outcome');
    await expect(outcome).toHaveAttribute('data-state', /./, { timeout: end() });
    // The client's own drop, 25 s after it sent, would say `overdue`.
    const words = 'ended early, no rows came: deadline';
    await ended(page, 'terminal', 504, words, 'deadline', end);
    expect(answered(rig, 504)).toStrictEqual({
      kind: 'terminal',
      handle: rig.handle(),
      effectiveDeadline: { timeoutMs: 8_000n, clamped: false },
      body: { kind: 'reason', reason: 'deadline', rowsReturned: 0n },
    });
    expect(await rows(page)).toEqual([]);
    await over(page, rig, end);
    // The further run is a read, whose deadline is another and is not replaced.
    expect(rig.between.replaced()).toBe(1);
    await rig.asked('POST /query 504', 'POST /query');
  });
});

test('a write whose answer breaks off is unknown, and was stored', async ({ page, site }) => {
  await cased(async (own) => {
    const between = forwarder(site.database, { breakAt: 20 });
    own.later(async () => between.close());
    const served = await staticServer(HARNESS, await own.listen(between.listener));
    own.later(() => served.close());
    const asked = await loadPage(page, { ...served, database: site.database }, [BROKEN]);
    const m = `m${randomUUID().replaceAll('-', '')}`;
    // Together, so that a failed submit leaves no wait behind it.
    const [response] = await Promise.all([
      page.waitForResponse(`${served.origin}/query`, { timeout: 10_000 }),
      submit(page, 'CREATE (:Broken {m: $m}) RETURN $m AS v', 'write', `{"m":"${m}"}`),
    ]);
    expect(response.status()).toBe(200);
    const words = 'unknown, the statement may have run: network, any rows shown may not be all';
    // The break can reach the worker before it has taken the headers.
    await ended(page, 'failure', /^(200|null)$/, words, 'unknown');
    await expect(page.locator('#outcome')).toHaveAttribute('data-released', '{}');
    expect(await rows(page)).toEqual([]);

    // Before it was broken, the server's answer was a whole and successful one.
    const handle = served.log.find(({ path }) => path === '/query')?.sent?.handle as string;
    const answer = between.answer(handle);
    expect(answer?.status).toBe(200);
    expect(decodeResponse(answer?.body ?? '')).toStrictEqual({
      handle,
      effectiveDeadline: { timeoutMs: 20_000n, clamped: false },
      body: { kind: 'write', columns: ['v'], rows: [[m]] },
    });
    await storedOnce(site.database, 'Broken', m);

    // A client that had shut down would release a run too, and takes no further one.
    await submit(page, 'RETURN 1 AS v', 'read');
    await ended(page, 'stream', 200, 'complete', 'complete');
    await asked('POST /query 200 cut', 'POST /query');
  });
});
