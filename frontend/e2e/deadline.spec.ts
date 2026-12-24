/** A run's deadline: what is sent to the real server, and the drop when no answer comes. */
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { decodeResponse } from '@grax/wire';
import { expect, type Page } from '@playwright/test';
import { REPOSITORY } from '../scripts/repository.ts';
import { closing } from './closing.ts';
import { holding } from './holding.ts';
import { ended, endTimed, rows, submit } from './page.ts';
import { loadPage, test } from './served.ts';
import { staticServer } from './static-server.ts';
import { storedOnce } from './stored.ts';

/** The worker drops its request when the deadline and its margin are over. */
const ABORTED = /^request failed: .*\/query net::ERR_ABORTED$/;
const WRITE = 'CREATE (n:Timed) RETURN 1 AS v';

const field = (page: Page) => page.getByLabel('Deadline (ms)');

test('a run sends the deadline of its mode, or the one written', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  const outcome = page.locator('#outcome');
  const complete = async (statement: string, mode: 'read' | 'write') => {
    await submit(page, statement, mode);
    await expect(outcome).toHaveAttribute('data-state', 'complete');
  };
  await complete(WRITE, 'write');
  await field(page).fill('40000');
  await complete(WRITE, 'write');
  await field(page).fill('');
  await complete('RETURN 1 AS v', 'read');
  await field(page).fill('19999');
  await submit(page, WRITE, 'write');
  await expect(outcome).toHaveText('not sent');
  // The refused run made no request.
  await asked('POST /query', 'POST /query', 'POST /query');
  const sent = site.log.flatMap(({ path, sent }) => (path === '/query' ? [sent?.timeoutMs] : []));
  expect(sent).toStrictEqual([20_000, 40_000, null]);
});

test('a write with no answer in time is dropped by the client', async ({ page, site }) => {
  test.setTimeout(90_000);
  await closing(async (own) => {
    const relay = holding(site.database, { bytes: 20 });
    own.later(async () => relay.close());
    const served = await staticServer(
      join(REPOSITORY, 'target/frontend/dist'),
      await own.listen(relay.listener),
    );
    own.later(() => served.close());
    const front = { ...served, database: site.database };
    const asked = await loadPage(page, front, [ABORTED, ABORTED]);
    const statement = 'CREATE (:Dropped {m: $m}) RETURN $m AS v';
    const marker = () => `m${randomUUID().replaceAll('-', '')}`;
    const half = marker();
    const none = marker();
    /** Each step is given what is left when it begins. */
    const fill = async (m: string, left: () => number) => {
      await page.getByLabel('Statement').fill(statement, { timeout: left() });
      await page.getByLabel('Parameters').fill(`{"m":"${m}"}`, { timeout: left() });
      await page.getByLabel('Mode').selectOption('write', { timeout: left() });
    };
    // Each of these is awaited long after it is begun: should a line before that fail, its own
    // rejection is taken here, and a later await still throws.
    const early = <T>(wait: Promise<T>) => {
      wait.catch(() => {});
      return wait;
    };
    await fill(half, () => 10_000);
    // One instant, well inside the server's 20 s, by which the server must be seen to have finished
    // both statements, before the client drops either. It is reckoned from before the first is sent.
    const by = performance.now() + 15_000;
    const within = () => {
      const ms = by - performance.now();
      if (ms <= 0) throw new Error('both statements were not seen finished in time');
      return ms;
    };
    const handles = async (count: number) => {
      await expect.poll(() => relay.held(), { timeout: within() }).toHaveLength(count);
      return relay.held();
    };

    // Only the first can get headers: the second is silent.
    const headers = early(page.waitForResponse(`${served.origin}/query`, { timeout: within() }));
    const first = early(endTimed(page, '#run', '#outcome'));
    const [halfSent = ''] = await handles(1);
    await fill(none, within);
    relay.arm(1, { silent: true });
    const second = early(endTimed(page, '#alongside', '#others li'));
    const withheld = (await handles(2)).find((handle) => handle !== halfSent) ?? '';
    expect((await headers).status()).toBe(200);

    // The server has finished both, well inside its 20 s.
    for (const [handle, m] of [
      [halfSent, half],
      [withheld, none],
    ] as const) {
      await expect.poll(() => relay.upstream(handle)?.status, { timeout: within() }).toBe(200);
      expect(decodeResponse(relay.upstream(handle)?.body ?? '')).toStrictEqual({
        handle,
        effectiveDeadline: { timeoutMs: 20_000n, clamped: false },
        body: { kind: 'write', columns: ['v'], rows: [[m]] },
      });
    }
    // Neither has been dropped yet.
    expect([relay.left(halfSent), relay.left(withheld)]).toEqual([false, false]);
    await storedOnce(site.database, 'Dropped', half, within());
    await storedOnce(site.database, 'Dropped', none, within());
    // All of that was in time, and still neither is dropped.
    expect(performance.now()).toBeLessThan(by);
    expect([relay.left(halfSent), relay.left(withheld)]).toEqual([false, false]);

    // The deadline and the margin, from the click: the worker's timer begins after it.
    for (const took of await Promise.all([first, second])) {
      // A timer may fire a little early.
      expect(took).toBeGreaterThanOrEqual(24_990);
      expect(took).toBeLessThan(35_000);
    }
    const words = 'unknown, the statement may have run: overdue, any rows shown may not be all';
    await ended(page, 'failure', 200, words, 'unknown');
    await expect(page.locator('#outcome')).toHaveAttribute('data-released', '{}');
    const item = page.locator('#others li');
    await expect(item.locator('span')).toHaveText(words);
    await expect(item).toHaveAttribute('data-state', 'unknown');
    await expect(item).toHaveAttribute('data-released', '{}');
    expect(await rows(page)).toEqual([]);

    await expect
      .poll(() => [relay.left(halfSent), relay.left(withheld)], { timeout: 10_000 })
      .toEqual([true, true]);
    expect(served.log.flatMap(({ sent }) => (sent ? [sent.handle] : []))).toEqual([
      halfSent,
      withheld,
    ]);
    await storedOnce(site.database, 'Dropped', half);
    await storedOnce(site.database, 'Dropped', none);
    // The worker released both: a client that had shut down would have too, and takes no run now.
    await submit(page, 'RETURN 1 AS v', 'read');
    await expect(page.locator('#outcome')).toHaveAttribute('data-state', 'complete');
    // No cancel, up to the end: the log holds these three and nothing else.
    await asked('POST /query 200 cut', 'POST /query 0 cut', 'POST /query');
  });
});
