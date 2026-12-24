/** Three runs of the page go to the server, a fourth is refused, and room comes back. */
import { join } from 'node:path';
import { expect } from '@playwright/test';
import { REPOSITORY } from '../scripts/repository.ts';
import { closing } from './closing.ts';
import { holding } from './holding.ts';
import { ended } from './page.ts';
import { loadPage, test } from './served.ts';
import { staticServer } from './static-server.ts';

const REFUSED = 'not sent: too-many-runs';

test('a fourth run is refused and not sent until one of three is released', async ({
  page,
  site,
}) => {
  test.setTimeout(60_000);
  await closing(async ({ listen, later }) => {
    // The header and the row pass; the terminal is held.
    const relay = holding(site.database, { lines: 2, count: 3 });
    later(async () => relay.close());
    const held = await listen(relay.listener);
    const served = await staticServer(join(REPOSITORY, 'target/frontend/dist'), held);
    later(() => served.close());
    const front = { ...served, database: site.database };
    const asked = await loadPage(page, front, [/^request failed: .*\/query net::ERR_ABORTED$/]);
    await page.getByRole('textbox', { name: 'Statement' }).fill('RETURN 1 AS one');
    const alongside = () => page.getByRole('button', { name: 'Start alongside' }).click();
    const run = () => page.getByRole('button', { name: 'Run' }).click();
    const others = page.locator('#others li');
    const words = (at: number) => others.nth(at).locator('span');
    const released = async (at: number) => {
      await expect(others.nth(at)).toHaveAttribute('data-released', '{}');
      // Nothing is left to close.
      await expect(others.nth(at).getByRole('button')).toHaveCount(0);
    };
    for (const at of [0, 1, 2]) {
      await alongside();
      await expect.poll(() => relay.held()).toHaveLength(at + 1);
      await expect(words(at)).toHaveText('running');
    }
    const [first = '', , third = ''] = relay.held();

    await run();
    const outcome = page.locator('#outcome');
    await expect(outcome).toHaveText(REFUSED);
    for (const name of ['data-kind', 'data-status', 'data-state']) {
      await expect(outcome).not.toHaveAttribute(name);
    }
    await expect(page.getByRole('button', { name: 'Run' })).toBeEnabled();
    await alongside();
    await expect(words(3)).toHaveText(REFUSED);
    const handles = () => served.log.flatMap(({ sent }) => (sent ? [sent.handle] : []));
    expect(new Set(handles()).size).toBe(3);
    expect(handles()).toHaveLength(3);

    // One ends, and there is room for one.
    relay.release(first);
    await expect(words(0)).toHaveText('complete');
    await expect(others.nth(0)).toHaveAttribute('data-state', 'complete');
    await released(0);
    await run();
    await ended(page, 'stream', 200, 'complete', 'complete');
    await expect(outcome).toHaveAttribute('data-released', '{}');

    // One is closed: with the third still held, there is room for two.
    await others.nth(1).getByRole('button', { name: 'Close' }).click();
    await expect(words(1)).toHaveText('failed, any rows shown may not be all: aborted');
    await released(1);
    // The relay has learned of the close: what it holds from here on are the replacements.
    await expect.poll(() => relay.held()).toEqual([third]);
    relay.arm(2);
    for (const at of [0, 1]) {
      const before = relay.held();
      await alongside();
      await expect.poll(() => relay.held()).toHaveLength(at + 2);
      expect(relay.held().slice(0, -1)).toEqual(before);
    }
    await alongside();
    await expect(words(6)).toHaveText(REFUSED);

    for (const handle of relay.held()) relay.release(handle);
    for (const at of [2, 4, 5]) {
      await expect(words(at)).toHaveText('complete');
      await released(at);
    }
    expect(handles()).toHaveLength(6);
    await asked(
      'POST /query',
      'POST /query 200 cut',
      'POST /query',
      'POST /query',
      'POST /query',
      'POST /query',
    );
  });
});
