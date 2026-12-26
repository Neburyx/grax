/**
 * A write is stored at most once and is never said to have failed, though the browser sends a
 * statement again by itself when a connection that it has used before is reset. Each wait is for
 * something seen, or for a time that must at least have passed. The cases still have upper bounds
 * that a slow machine can miss, and then fail: a reset must reach the browser before the client
 * gives the run up, 25 s after it was sent, or 65 s under the raised limit.
 */
import { randomUUID } from 'node:crypto';
import { expect, type Page } from '@playwright/test';
import { APP } from '../scripts/outputs.ts';
import { editor, paste } from './editor-page.ts';
import { resendProxy } from './resend-proxy.ts';
import { withServer } from './served.ts';
import { staticServer } from './static-server.ts';
import { storedOnce } from './stored.ts';

/** The longest a thing that is waited for may take on a busy machine before the case gives up. */
const SEEN = { timeout: 60_000 };
/** A server forgets no handle sooner than this after its statement has ended, and then some. */
const PAST_30_S = 31_000;
const UNKNOWN = 'Outcome unknown';
/** What a card says of a resent write that the server refused for its handle. */
const REFUSAL = [
  /\(INVALID_ARGUMENT\)$/,
  'This statement may or may not have changed data. Check the data before you run it again: a second run could write twice.',
  'The statement was refused or may already have run.',
];

const test = withServer.extend<{ network: Awaited<ReturnType<typeof resendProxy>> }>({
  network: async ({ page, database }, use) => {
    const server = await staticServer(APP, database);
    const network = await resendProxy(server.origin);
    try {
      const schema = page.waitForResponse(`${network.origin}/schema`, SEEN);
      await page.goto(network.origin);
      await expect(page.locator('html[data-ready]')).toHaveCount(1, SEEN);
      // The proxy closes the connection that it came on. Were it still out, it could take the warm
      // one after the warm-up, and close that.
      await (await schema).finished();
      // The connection that the write then goes out on.
      await run(page, 'MATCH (n:Warm) RETURN n');
      await expect(card(page).getByRole('heading')).toHaveText('Complete', SEEN);
      await use(network);
      expect(server.violations).toEqual([]);
    } finally {
      await network.close();
      await server.close();
    }
  },
});
test.describe.configure({ timeout: 180_000 });

const card = (page: Page) => page.getByRole('article').first();
async function run(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
}
/** A write of one node that can be told apart from every other. */
function write() {
  const label = `R${randomUUID().replaceAll('-', '')}`;
  return { label, statement: `CREATE (:${label} {m: 'once'})` };
}
const after = (ms: number) => new Promise((done) => setTimeout(done, ms));

/**
 * What came of the one write that the page was asked for: so many requests, all with one handle, the
 * first on a connection used before and each further one on a new one; and one card.
 */
async function sent(
  page: Page,
  network: Awaited<ReturnType<typeof resendProxy>>,
  requests: number,
) {
  const [, ...writes] = network.statements;
  expect(writes).toHaveLength(requests);
  const [first, ...again] = writes;
  expect(first?.ordinal).toBeGreaterThan(1);
  for (const each of again) {
    expect(each.handle).toBe(first?.handle);
    expect(each.ordinal).toBe(1);
  }
  await expect(page.getByRole('article')).toHaveCount(2);
  return writes;
}
/** The server's answer to a handle that it still keeps. */
const REFUSED = expect.stringContaining('"INVALID_ARGUMENT"');

test('reset after the commit: sent again, refused, and the outcome unknown', async ({
  page,
  database,
  network,
}) => {
  const { label, statement } = write();
  network.plan('hold');
  await run(page, statement);
  const held = await network.held(0);
  await held.answered;
  await storedOnce(database, label, 'once', SEEN.timeout);
  held.reset();
  await expect(card(page).getByRole('heading')).toHaveText(UNKNOWN, SEEN);
  const [, again] = await sent(page, network, 2);
  expect(again?.answer?.body).toEqual(REFUSED);
  await expect(card(page).locator('p')).toHaveText(REFUSAL);
  await storedOnce(database, label, 'once', SEEN.timeout);
});

test('the answer to the second sending lost too: no third', async ({ page, database, network }) => {
  const { label, statement } = write();
  network.plan('hold', 'hold');
  await run(page, statement);
  for (const at of [0, 1]) {
    const held = await network.held(at);
    await held.answered;
    await storedOnce(database, label, 'once', SEEN.timeout);
    held.reset();
  }
  await expect(card(page).getByRole('heading')).toHaveText(UNKNOWN, SEEN);
  await expect(card(page).locator('p').first()).toHaveText('The connection to the server broke.');
  await sent(page, network, 2);
  await storedOnce(database, label, 'once', SEEN.timeout);
});

test('reset after the client has given up: nothing is sent again', async ({
  page,
  database,
  network,
}) => {
  const { label, statement } = write();
  network.plan('hold');
  const asked = Date.now();
  await run(page, statement);
  const held = await network.held(0);
  await held.answered;
  const answered = Date.now();
  await storedOnce(database, label, 'once', SEEN.timeout);
  // The client's own drop: its 20 s and the 5 s after.
  await held.left;
  expect(Date.now() - asked).toBeGreaterThan(24_000);
  await after(answered + PAST_30_S - Date.now());
  held.reset();
  await after(10_000);
  await expect(card(page).getByRole('heading')).toHaveText(UNKNOWN, SEEN);
  await expect(card(page).locator('p').first()).toHaveText('No complete answer came in time.');
  await sent(page, network, 1);
  await storedOnce(database, label, 'once', SEEN.timeout);
});

test('reset before anything was passed on: sent again, and saved once', async ({
  page,
  database,
  network,
}) => {
  const { label, statement } = write();
  network.plan('drop');
  await run(page, statement);
  await expect(card(page).getByRole('heading')).toHaveText('Saved', SEEN);
  const [first] = await sent(page, network, 2);
  expect(first?.answer).toBeUndefined();
  await storedOnce(database, label, 'once', SEEN.timeout);
});

test('a raised limit, reset after 30 s: sent again and still refused', async ({
  page,
  database,
  network,
}) => {
  const { label, statement } = write();
  await page.getByRole('combobox', { name: 'Time limit' }).selectOption('60000');
  network.plan('hold');
  await run(page, statement);
  const held = await network.held(0);
  await held.answered;
  await storedOnce(database, label, 'once', SEEN.timeout);
  let gone = false;
  void held.left.then(() => {
    gone = true;
  });
  await after(PAST_30_S);
  // The client waits 65 s: a write so slow that it has given up by now would prove nothing.
  expect(gone).toBe(false);
  held.reset();
  await expect(card(page).getByRole('heading')).toHaveText(UNKNOWN, SEEN);
  const [, again] = await sent(page, network, 2);
  expect(again?.answer?.body).toEqual(REFUSED);
  await expect(card(page).locator('p')).toHaveText(REFUSAL);
  await storedOnce(database, label, 'once', SEEN.timeout);
});
