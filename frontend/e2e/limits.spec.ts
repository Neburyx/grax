/** The client's limits against the real server. Nothing here is timed or reported. */
import { randomUUID } from 'node:crypto';
import { decodeHealth } from '@grax/wire';
import { expect, type Request } from '@playwright/test';
import { HARNESS } from '../scripts/outputs.ts';
import { closing } from './closing.ts';
import { holding } from './holding.ts';
import { ended, rows, submit } from './page.ts';
import { loadPage, test } from './served.ts';
import { staticServer } from './static-server.ts';

const activeReads = (database: string) => async () => {
  const answer = await fetch(`${database}/health`, { signal: AbortSignal.timeout(10_000) });
  return decodeHealth(await answer.text()).activeReads;
};

test('a result over the byte limit is cut, and its statement cancelled', async ({ page, site }) => {
  test.setTimeout(90_000);
  await closing(async ({ listen, later }) => {
    // The server's connection stays open: only the cancel can end its statement.
    const relay = holding(site.database, { lines: 40, keep: true });
    later(async () => relay.close());
    const held = await listen(relay.listener);
    const served = await staticServer(HARNESS, held);
    later(() => served.close());
    const front = { ...served, database: site.database };
    const failing = [/^request failed: .*\/query net::ERR_ABORTED$/];
    const asked = await loadPage(page, front, failing);
    // The client waits only so long for the answer to its cancel, which a busy server can outlast:
    // the browser then breaks the request off. Either end is taken, as the browser saw it.
    let given: 'answered' | 'broken off' | undefined;
    const cancelling = (request: Request) => request.url().endsWith('/query/cancel');
    page.context().on('requestfinished', (request) => {
      if (cancelling(request)) given = 'answered';
    });
    page.context().on('requestfailed', (request) => {
      if (cancelling(request)) given = 'broken off';
    });
    const reads = activeReads(site.database);
    await expect.poll(reads).toBe(0n);
    await page.getByRole('checkbox', { name: 'Count rows only' }).check();
    // Records of 10,029 bytes under a header of 53. The server sends rows a batch of 1,024 at a
    // time and keeps a few batches ready: so many rows that it cannot have made them all.
    const params = `{"rows":[${Array(32_768).fill(0)}],"v":"${'x'.repeat(10_000)}"}`;
    // The server ends a statement by itself 30 s after it began: what is seen later proves nothing.
    const deadline = performance.now() + 25_000;
    const left = () => {
      const ms = deadline - performance.now();
      if (ms <= 0) throw new Error('25 s have passed since the statement was sent');
      return ms;
    };
    await submit(page, 'UNWIND $rows AS r RETURN $v AS v', 'read', params);
    // Under the limit still, and stopped: the statement is running.
    await expect.poll(() => relay.held()).toHaveLength(1);
    const [handle = ''] = relay.held();
    await expect.poll(reads).toBe(1n);
    // Past the limit, and stopped again with rows that the server has not sent.
    relay.release(handle, 5_300);

    // 5,227 rows are 52,421,636 bytes with the header; one more would pass 52,428,800.
    const words = 'cut at the byte limit, rows shown are not all: 5227 rows in 52421636 bytes';
    await ended(page, 'cut', 200, words, 'cut');
    const outcome = page.locator('#outcome');
    await expect(outcome).toHaveAttribute('data-released', '{}');
    await expect.poll(reads, { timeout: left() }).toBe(0n);
    left();
    expect(relay.open(handle)).toBe(true);
    const told = JSON.parse((await outcome.getAttribute('data-tally')) ?? '');
    expect([told.columns, told.rows]).toEqual([['v'], 5_227]);
    expect(told.bytes).toEqual([53, ...Array(5_227).fill(10_029)]);
    await expect(page.locator('#result tr')).toHaveCount(0);
    // The server's own note of it may come after the browser's.
    const noted = () => served.log.find(({ path }) => path === '/query/cancel');
    await expect.poll(() => given && (noted()?.cut || noted()?.status)).toBeTruthy();
    const { cut, status } = noted() ?? {};
    // Broken off before the answer's headers, or after them.
    const broken = cut && (status === 0 || status === 200) ? ` ${status} cut` : '';
    if (given === 'broken off')
      failing.push(/^request failed: .*\/query\/cancel net::ERR_ABORTED$/);
    await asked('POST /query 200 cut', `POST /query/cancel${broken}`);
    // Once, and the statement is over on the server, as was seen above.
    const sent = served.log.flatMap(({ path, sent }) => (sent ? [[path, sent.handle]] : []));
    expect(sent).toEqual([
      ['/query', handle],
      ['/query/cancel', handle],
    ]);
  });
});

test('a write that returns too many rows is complete, and shows what may be kept', async ({
  page,
  site,
}) => {
  const asked = await loadPage(page, site);
  const m = `m${randomUUID().replaceAll('-', '')}`;
  const numbers = Array.from({ length: 10_001 }, (_, at) => at);
  const params = `{"rows":[${numbers}],"m":"${m}"}`;
  await submit(page, 'UNWIND $rows AS r CREATE (:Many {m: $m}) RETURN r', 'write', params);
  await ended(page, 'response', 200, 'complete, 1 more rows not shown', 'complete');
  await expect(page.locator('#outcome')).toHaveAttribute('data-released', '{}');
  const shown = await rows(page);
  expect(shown).toHaveLength(10_001);
  expect(shown).toEqual([['"r"'], ...numbers.slice(0, 10_000).map((n) => [`${n}`])]);
  // The write is whole, whatever the page kept of the answer.
  await submit(page, `MATCH (n:Many {m: '${m}'}) RETURN count(n) AS c`, 'read');
  await ended(page, 'stream', 200, 'complete', 'complete');
  expect(await rows(page)).toEqual([['"c"'], ['10001']]);
  await asked('POST /query', 'POST /query');
});
