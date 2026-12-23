/** Stop, against the real server, behind a relay that holds the answer back. */
import { randomBytes, randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { decodeHealth, decodeResponse, encodeQueryHandle, encodeRequest } from '@grax/wire';
import { expect, type Page } from '@playwright/test';
import { REPOSITORY } from '../scripts/repository.ts';
import { closing, type Own } from './closing.ts';
import { type Holding, holding } from './holding.ts';
import { ended, rows, stopTimed, submit } from './page.ts';
import { loadPage, test } from './served.ts';
import { staticServer } from './static-server.ts';

type Site = Parameters<typeof loadPage>[1];
/** The worker breaks off its request when the wait after Stop is over. */
const ABORTED = /^request failed: .*\/query net::ERR_ABORTED$/;

/** The built page in front of a relay that holds the first answer and keeps its connection. */
async function held(own: Own, page: Page, site: Site, how: Holding, failing: RegExp[]) {
  const relay = holding(site.database, { ...how, keep: true });
  own.later(async () => relay.close());
  const served = await staticServer(
    join(REPOSITORY, 'target/frontend/dist'),
    await own.listen(relay.listener),
  );
  own.later(() => served.close());
  const asked = await loadPage(page, { ...served, database: site.database }, failing);
  /** The statement that each request of the page named, by its path. */
  const named = () => served.log.flatMap(({ path, sent }) => (sent ? [[path, sent.handle]] : []));
  return { relay, asked, named, origin: served.origin };
}

async function health(database: string) {
  const answer = await fetch(`${database}/health`, { signal: AbortSignal.timeout(2_000) });
  return decodeHealth(await answer.text());
}

/** The wait is the client's 2 s: a slow machine only makes the end later, never sooner. */
function waited(ms: number) {
  // A timer may fire a little early.
  expect(ms).toBeGreaterThanOrEqual(1_990);
  expect(ms).toBeLessThan(10_000);
}

async function told(page: Page, status: number | RegExp, state: string, words: string) {
  await ended(page, 'failure', status, words, state);
  await expect(page.locator('#outcome')).toHaveAttribute('data-released', '{}');
}

test('Stop releases a running read on the server', async ({ page, site }) => {
  test.setTimeout(90_000);
  await closing(async (own) => {
    // The server's connection stays open: only the cancel can end its statement.
    const { relay, asked, named } = await held(own, page, site, { lines: 2 }, [ABORTED]);
    const reads = async () => (await health(site.database)).activeReads;
    await expect.poll(reads).toBe(0n);
    expect((await health(site.database)).readQueueDepth).toBe(0n);
    // About 128 MiB, made 1,024 rows at a time: the server cannot have made them all.
    const value = 'x'.repeat(2_048);
    const params = `{"rows":[${Array(65_536).fill(0)}],"v":"${value}"}`;
    // The server ends a statement by itself 30 s after it began: what is seen later proves nothing.
    const deadline = performance.now() + 25_000;
    await submit(page, 'UNWIND $rows AS r RETURN $v AS v', 'read', params);
    await expect.poll(() => relay.held()).toHaveLength(1);
    const [handle = ''] = relay.held();
    await expect.poll(reads).toBe(1n);
    expect(relay.open(handle)).toBe(true);
    // The page has taken what the relay let through: the header and one row.
    await expect(page.locator('#result tr')).toHaveCount(2, {
      timeout: Math.max(1, deadline - performance.now()),
    });

    const by = Math.min(performance.now() + 10_000, deadline);
    const left = () => {
      const ms = by - performance.now();
      if (ms <= 0) throw new Error('the read was not released in time');
      return ms;
    };
    waited(await stopTimed(page, left()));
    await expect.poll(reads, { timeout: left() }).toBe(0n);
    left();
    // The server has seen no disconnect.
    expect(relay.open(handle)).toBe(true);
    await told(page, 200, 'stopped', 'stopped, any rows shown may not be all');
    expect(await rows(page)).toEqual([['"v"'], [`"${value}"`]]);
    await asked('POST /query 200 cut', 'POST /query/cancel');
    expect(named()).toEqual([
      ['/query', handle],
      ['/query/cancel', handle],
    ]);
  });
});

test('a write that Stop gives up on is unknown, and was stored', async ({ page, site }) => {
  await closing(async (own) => {
    const kept = await held(own, page, site, { lines: 0 }, [ABORTED]);
    const { relay, asked, named, origin } = kept;
    const m = `m${randomUUID().replaceAll('-', '')}`;
    /** What the database holds, asked past the page and its relay. */
    const stored = async () => {
      const statement = `MATCH (n:Stopped {m: '${m}'}) RETURN count(n) AS c`;
      const queryHandle = encodeQueryHandle(randomBytes(16));
      const answer = await fetch(`${site.database}/query`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: encodeRequest({ queryHandle, statement, mode: 'read', framing: 'json' }),
        signal: AbortSignal.timeout(5_000),
      });
      expect(answer.status).toBe(200);
      const { handle, body } = decodeResponse(await answer.text());
      expect(handle).toBe(queryHandle);
      expect(body).toStrictEqual({
        kind: 'rows',
        columns: ['c'],
        rows: [[{ type: 'int', value: 1 }]],
      });
    };
    // Together, so that a failed submit leaves no wait behind it.
    const [response] = await Promise.all([
      page.waitForResponse(`${origin}/query`, { timeout: 10_000 }),
      submit(page, 'CREATE (:Stopped {m: $m}) RETURN $m AS v', 'write', `{"m":"${m}"}`),
    ]);
    await expect.poll(() => relay.held()).toHaveLength(1);
    const [handle = ''] = relay.held();
    // The browser has the answer's headers, so the worker has the whole wait to take them.
    expect(response.status()).toBe(200);
    // Before Stop, while the page has been told nothing.
    await stored();
    await expect(page.locator('#outcome')).toHaveText('running');

    waited(await stopTimed(page));
    const words = 'unknown, the statement may have run: stopped, any rows shown may not be all';
    // A worker that takes the headers only after its wait is over records no status.
    await told(page, /^(200|null)$/, 'unknown', words);
    expect(await rows(page)).toEqual([]);
    // The statement was over: the server refuses its cancel.
    await asked('POST /query 200 cut', 'POST /query/cancel 400');
    expect(named()).toEqual([
      ['/query', handle],
      ['/query/cancel', handle],
    ]);
    await stored();
  });
});
