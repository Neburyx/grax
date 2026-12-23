/** Every shape of an answer that the real server can be made to give, and what the page makes of it. */
import { randomBytes, randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { decodeHealth, encodeQueryHandle, encodeRequest } from '@grax/wire';
import { expect, type Request } from '@playwright/test';
import { REPOSITORY } from '../scripts/repository.ts';
import { altering, type Change } from './altering.ts';
import { closing } from './closing.ts';
import { holding } from './holding.ts';
import { ended, rows, submit } from './page.ts';
import { loadPage, test } from './served.ts';
import { staticServer } from './static-server.ts';

type Site = Parameters<typeof loadPage>[1];
const NOT_ALL = 'rows shown may not be all';
const BIG = 'x'.repeat(900 * 1024);

/** Each test makes its own data, under its own marker. */
const marker = () => `m${randomUUID().replaceAll('-', '')}`;
const nodes = (count: number, node: string) => Array(count).fill(node).join(', ');

/** Fills the database, past the page and its log. */
async function seed(site: Site, statement: string) {
  const queryHandle = encodeQueryHandle(randomBytes(16));
  const answer = await fetch(`${site.database}/query`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: encodeRequest({ queryHandle, statement, mode: 'write' }),
  });
  expect(await answer.text()).toContain('"kind":"write"');
}

test('a read is a stream that ends clean', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  const m = marker();
  await seed(site, `CREATE ${nodes(3, `(:Clean {m: '${m}'})`)}`);
  await submit(page, `MATCH (n:Clean {m: '${m}'}) RETURN n.m AS v`, 'read');
  await ended(page, 'stream', 200, 'complete', 'complete');
  expect(await rows(page)).toEqual([['"v"'], [`"${m}"`], [`"${m}"`], [`"${m}"`]]);
  await asked('POST /query');
});

test('a failure before the first row is a stream with an error status', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  const m = marker();
  await seed(site, `CREATE ${nodes(2, `(:Sum {m: '${m}', v: 9223372036854775807})`)}`);
  await submit(page, `MATCH (n:Sum {m: '${m}'}) RETURN sum(n.v) AS s`, 'read');
  await ended(page, 'stream', 500, `failed, ${NOT_ALL}: ARITHMETIC_OVERFLOW`, 'failed');
  expect(await rows(page)).toEqual([['"s"']]);
  await asked('POST /query 500');
});

test('a failure after 1,024 rows keeps them and is not complete', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  const m = marker();
  const nested = (depth: number, value: string) => '['.repeat(depth) + value + ']'.repeat(depth);
  await seed(site, `CREATE ${nodes(1024, `(:Depth {m: '${m}', p: 0})`)}`);
  // Created last, so read last: its value is one level too deep for the answer.
  await seed(site, `CREATE (:Depth {m: '${m}', p: ${nested(40, '0')}})`);
  await submit(page, `MATCH (n:Depth {m: '${m}'}) RETURN ${nested(25, 'n.p')} AS v`, 'read');
  await ended(page, 'stream', 200, `failed, ${NOT_ALL}: RESOURCE_LIMIT`, 'failed');
  expect(await rows(page)).toEqual([['"v"'], ...Array(1024).fill([nested(25, '0')])]);
  await asked('POST /query');
});

test('a row that cannot be written cuts the body: a failure', async ({ page, site }) => {
  const asked = await loadPage(page, site, [
    /^request failed: .*\/query net::ERR_INCOMPLETE_CHUNKED_ENCODING$/,
  ]);
  const m = marker();
  // Enough rows before the large one that the server has sent some before it fails.
  await seed(site, `CREATE ${nodes(2048, `(:Cut {m: '${m}', v: 's'})`)}`);
  await seed(site, `CREATE (:Cut {m: '${m}', v: '${BIG}'})`);
  // Each value is within the bound of a cell; the two of the last row are over that of a record.
  await submit(page, `MATCH (n:Cut {m: '${m}'}) RETURN n.v AS a, n.v AS b`, 'read');
  // The connection may be found broken before anything of the answer is read.
  await ended(page, 'failure', /^(200|null)$/, `failed, any ${NOT_ALL}: network`, 'failed');
  const shown = await rows(page);
  const all = [['"a"', '"b"'], ...Array(2048).fill(['"s"', '"s"'])];
  expect(shown).toEqual(all.slice(0, shown.length));
  // The page's server had the status before the body broke off.
  await asked('POST /query 200 cut');
});

test('a refused delete is a terminal alone', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  const m = marker();
  await seed(site, `CREATE (:Held {m: '${m}'})-[:R]->(:Held {m: '${m}'})`);
  await submit(page, `MATCH (n:Held {m: '${m}'})-[:R]->() DELETE n`, 'write');
  await ended(page, 'terminal', 409, 'failed, no rows came: NODE_HAS_EDGES', 'failed');
  expect(await rows(page)).toEqual([]);
  await asked('POST /query 409');
});

test('a write, an index and a plan are one document each', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  const m = marker();
  await submit(page, `CREATE (n:Made {m: '${m}'}) RETURN n.m`, 'write');
  await ended(page, 'response', 200, 'complete', 'complete');
  expect(await rows(page)).toEqual([['"n.m"'], [`"${m}"`]]);
  await submit(page, `CREATE INDEX ON :${m}(p)`, 'write');
  const index = /^complete: index job \d+, index \d+, generation \d+, building$/;
  await ended(page, 'response', 200, index, 'complete');
  expect(await rows(page)).toEqual([]);
  for (const kind of ['EXPLAIN', 'PROFILE']) {
    await submit(page, `${kind} MATCH (n:Made {m: '${m}'}) RETURN n`, 'read');
    await ended(
      page,
      'response',
      200,
      'complete: a plan, which this page does not show',
      'complete',
    );
    expect(await rows(page)).toEqual([]);
  }
  await asked(...Array(4).fill('POST /query'));
});

test('a write answer over the bound of a record succeeds', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  const m = marker();
  await seed(site, `CREATE (:Large {m: '${m}', v: '${BIG}'})`);
  const statement = `MATCH (b:Large {m: '${m}'}) CREATE (:Copy {m: '${m}'}) RETURN b.v, b.v`;
  await submit(page, statement, 'write');
  await ended(page, 'response', 200, 'complete', 'complete');
  const [columns, values, ...more] = await rows(page);
  expect([columns, more]).toEqual([['"b.v"', '"b.v"'], []]);
  // By length and equality: a difference of this size is not printed.
  expect(values?.map((value) => [value.length, value === `"${BIG}"`])).toEqual(
    Array(2).fill([BIG.length + 2, true]),
  );
  await asked('POST /query');
});

test('a write whose answer is too large is committed all the same', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  const m = marker();
  const columns = Array.from({ length: 12 }, (_, at) => `b.v AS c${at}`).join(', ');
  await submit(page, `CREATE (b:Huge {m: '${m}', v: '${BIG}'}) RETURN ${columns}`, 'write');
  await ended(page, 'response', 200, 'complete: committed', 'committed');
  expect(await rows(page)).toEqual([]);
  await submit(page, `MATCH (b:Huge {m: '${m}'}) RETURN count(b) AS c`, 'read');
  await ended(page, 'stream', 200, 'complete', 'complete');
  expect(await rows(page)).toEqual([['"c"'], ['1']]);
  await asked('POST /query', 'POST /query');
});

test('a statement the server does not run is an error document', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  const m = marker();
  await seed(site, `CREATE (:Wide {m: '${m}', v: '${BIG}'})`);
  await submit(page, 'MATCH (', 'read');
  await ended(page, 'refused', 400, 'refused: SYNTAX_ERROR', 'failed');
  // One value is within both bounds; two in a row are over that of a record.
  await submit(page, `MATCH (b:Wide {m: '${m}'}) RETURN b.v AS a`, 'read');
  await ended(page, 'stream', 200, 'complete', 'complete');
  await submit(page, `MATCH (b:Wide {m: '${m}'}) RETURN b.v AS a, b.v AS b`, 'read');
  await ended(page, 'refused', 500, 'refused: RESPONSE_BUFFER_OVERFLOW', 'failed');
  expect(await rows(page)).toEqual([]);
  // Over the server's request cap: the client makes no request of it.
  await submit(page, `RETURN '${'y'.repeat(4 * 1024 * 1024)}'`, 'read');
  await expect(page.locator('#outcome')).toHaveText('not sent');
  await expect(page.locator('#outcome')).not.toHaveAttribute('data-kind');
  await expect(page.locator('#outcome')).not.toHaveAttribute('data-status');
  await expect(page.locator('#outcome')).not.toHaveAttribute('data-state');
  await asked('POST /query 400', 'POST /query', 'POST /query 500');
});

test('Stop ends a long answer, and its connection', async ({ page, site }) => {
  await closing(async ({ listen, later }) => {
    const held = await listen(holding(site.database, { lines: 2 }).listener);
    const served = await staticServer(join(REPOSITORY, 'target/frontend/dist'), held);
    later(() => served.close());
    const front = { ...served, database: site.database };
    const asked = await loadPage(page, front, [/^request failed: .*\/query net::ERR_ABORTED$/]);
    const m = marker();
    await seed(site, `CREATE ${nodes(64, `(:Long {m: '${m}'})`)}`);
    await expect(page.getByRole('button', { name: 'Stop' })).toBeDisabled();
    await submit(page, `MATCH (n:Long {m: '${m}'}) RETURN '${BIG}' AS v`, 'read');
    // The header and one row: no more comes while the connection lasts.
    await expect(page.locator('#result tr')).toHaveCount(2, { timeout: 30_000 });
    await page.getByRole('button', { name: 'Stop' }).click();
    await ended(page, 'failure', 200, `stopped, any ${NOT_ALL}`, 'stopped');
    const shown = await rows(page);
    expect(shown.map(([value]) => [value?.length, value === `"${BIG}"`])).toEqual([
      [3, false],
      [BIG.length + 2, true],
    ]);
    // By its path: the cancel is the last to arrive.
    await expect.poll(() => served.log.find(({ path }) => path === '/query')?.cut).toBe(true);
    await expect
      .poll(async () => {
        const signal = AbortSignal.timeout(2_000);
        return decodeHealth(await (await fetch(`${site.database}/health`, { signal })).text());
      })
      .toMatchObject({ activeReads: 0n });

    await submit(page, 'RETURN 1 AS one', 'read');
    await ended(page, 'stream', 200, 'complete', 'complete');
    expect(await rows(page)).toEqual([['"one"'], ['1']]);
    // All 64 rows are made at once. The server accepts the cancel if it comes before the statement is
    // retired, and refuses it after: either can be.
    const cancel = () => served.log.find(({ path }) => path === '/query/cancel');
    await expect.poll(() => cancel()?.status).toBeTruthy();
    const status = cancel()?.status;
    expect([200, 400]).toContain(status);
    await asked('POST /query 200 cut', `POST /query/cancel ${status}`, 'POST /query');
    const [stopped, cancelled] = served.log.flatMap(({ sent }) => (sent ? [sent.handle] : []));
    expect(cancelled).toBe(stopped);
  });
});

test('another version, on either side, is told as a mismatch and nothing is sent again', async ({
  page,
  site,
}) => {
  await closing(async ({ listen, later }) => {
    const changes: Change[] = ['request', 'none', 'answer-held', 'answer', 'terminal-held'];
    const proxy = await listen(altering(site.database, changes));
    const served = await staticServer(join(REPOSITORY, 'target/frontend/dist'), proxy);
    later(() => served.close());
    const front = { ...served, database: site.database };
    // The client gives up an answer as soon as it knows the version. The relay holds that of the
    // write and the one with the terminal open, so the browser says it of those two every time.
    const aborted = /^request failed: .*\/query net::ERR_ABORTED$/;
    const asked = await loadPage(page, front, [aborted, aborted]);
    const statements: Request[] = [];
    const givenUp: Request[] = [];
    page.context().on('request', (request) => {
      if (request.url() === `${front.origin}/query`) statements.push(request);
    });
    page.context().on('requestfailed', (request) => givenUp.push(request));
    const m = marker();
    const make = `CREATE (:Version {m: '${m}'})`;
    const count = `MATCH (n:Version {m: '${m}'}) RETURN count(n) AS c`;
    const told = (source: string) => `failed, any ${NOT_ALL}: version-mismatch (${source})`;

    // The server refuses the version of the request: nothing ran.
    await submit(page, make, 'write');
    await ended(page, 'version-mismatch', 400, told('refusal'), 'failed');
    await submit(page, count, 'read');
    await ended(page, 'stream', 200, 'complete', 'complete');
    expect(await rows(page)).toEqual([['"c"'], ['0']]);
    // The answer cannot be read; the write had run, and the page says only that it may have.
    await submit(page, make, 'write');
    await ended(
      page,
      'version-mismatch',
      200,
      'unknown, the statement may have run: version-mismatch (answer), any rows shown may not be all',
      'unknown',
    );
    expect(await rows(page)).toEqual([]);
    await submit(page, 'MATCH (', 'read');
    await ended(page, 'version-mismatch', 400, told('answer'), 'failed');
    // Only the terminal: the rows before it have been shown.
    await submit(page, count, 'read');
    await ended(page, 'version-mismatch', 200, told('answer'), 'failed');
    expect(await rows(page)).toEqual([['"c"'], ['1']]);

    // The next run is as any other, and finds that the write ran once.
    await submit(page, count, 'read');
    await ended(page, 'stream', 200, 'complete', 'complete');
    expect(await rows(page)).toEqual([['"c"'], ['1']]);
    await asked(
      'POST /query 400',
      'POST /query',
      'POST /query 200 cut',
      'POST /query 400',
      'POST /query 200 cut',
      'POST /query',
    );
    // Which of the six statements were given up: the third and the fifth.
    expect(givenUp.map((request) => statements.indexOf(request))).toEqual([2, 4]);
  });
});
