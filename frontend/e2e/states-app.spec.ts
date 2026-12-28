/** The ends that the application shows only with a database server of the case's own. */
import { mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, type Page, test } from '@playwright/test';
import { APP, OUTPUT } from '../scripts/outputs.ts';
import { REPOSITORY } from '../scripts/repository.ts';
import { closing, type Own } from './closing.ts';
import { editor, paste, readable, token } from './editor-page.ts';
import { forwarder, OCCUPANTS, occupy } from './occupy.ts';
import { serverProgram, startServer } from './server.ts';
import { staticServer } from './static-server.ts';

let program: string;
test.beforeAll(() => {
  // The first build of the server takes minutes.
  test.setTimeout(1_800_000);
  program = serverProgram(REPOSITORY, join(REPOSITORY, 'target/frontend/cargo'));
});

/** Closes what the case has left open: one that runs out of time may never come to do it itself. */
let leftOpen = async () => {};
test.afterEach(() => leftOpen());

/** The application, with a server of the case's own behind a forwarder, and every place taken. */
async function occupied(own: Own, page: Page, replace: [string, string]) {
  const database = await startServer({ command: [program], parent: tmpdir() });
  own.later(() => database.stop());
  const between = forwarder(database.origin, { replace });
  own.later(async () => between.close());
  const served = await staticServer(APP, await own.listen(between.listener));
  own.later(() => served.close());
  const errors: string[] = [];
  page.on('pageerror', (error) => errors.push(error.message));
  await page.goto(served.origin);
  await expect(page.locator('html[data-ready]')).toHaveCount(1);
  const occupants = occupy(own, database.origin, AbortSignal.timeout(20_000));
  expect(await occupants.statuses).toEqual(Array(OCCUPANTS).fill(200));
  return { between, served, errors };
}

const SUGGESTS =
  'If this statement only reads, turn on Read-only and run it again. A read-only run asks for up to 5 minutes.';
const offered = (page: Page) =>
  page.getByRole('button', { name: 'Turn on Read-only, offered by result 1' });
const readOnly = (page: Page) => page.getByRole('switch', { name: 'Read-only' });

test('a statement past its deadline says the limit that the server had', async ({ page }) => {
  test.setTimeout(120_000);
  await closing(
    async (own) => {
      // Sooner than the page can ask: it asks for 20 s at least.
      const rig = await occupied(own, page, ['"timeout_ms":20000', '"timeout_ms":8000']);
      await editor(page).click();
      await paste(page, 'RETURN 1 AS v');
      await page.getByRole('button', { name: 'Run', exact: true }).click();
      const card = page.getByRole('article');
      await expect(card.getByRole('heading')).toHaveText('Time limit reached', { timeout: 30_000 });
      await expect(card.locator('p')).toHaveText([
        'The server ended the answer at the 8 s time limit.',
        'No nodes, relationships or properties were changed.',
        SUGGESTS,
      ]);
      expect(rig.between.replaced()).toBe(1);
      await expect(card.locator('.box')).toHaveCSS(
        'background-color',
        await token(page, '--warn-bg'),
      );
      await expect(card.locator('.stops')).toHaveCount(0);
      const folder = join(OUTPUT, 'screenshots');
      mkdirSync(folder, { recursive: true });
      for (const colorScheme of ['light', 'dark'] as const) {
        await page.emulateMedia({ colorScheme });
        await readable(page, [
          ['.card h2 .end', '--warn'],
          ['.card p', '--text'],
          // The last button of the row itself, not that of a dialog kept in it.
          ['.tools button:not(dialog *)', '--text'],
        ]);
        for (const width of [1440, 800]) {
          await page.setViewportSize({ width, height: 900 });
          await page.screenshot({
            path: join(folder, `console-${colorScheme}-${width}-deadline.png`),
          });
        }
      }
      // The button turns the switch on and runs nothing; it is there while the switch is off.
      await expect(readOnly(page)).toHaveAttribute('aria-checked', 'false');
      // Not in the status, which is read out as the answer's words.
      await expect(card.locator('div[role="status"]').getByRole('button')).toHaveCount(0);
      await offered(page).press('Enter');
      await expect(readOnly(page)).toHaveAttribute('aria-checked', 'true');
      await expect(offered(page)).toHaveCount(0);
      await expect(card).toBeFocused();
      await expect(card).toHaveCount(1);
      expect(rig.between.replaced()).toBe(1);
      await readOnly(page).click();
      await expect(offered(page)).toBeVisible();
      expect([rig.served.violations, rig.errors]).toEqual([[], []]);
    },
    (close) => {
      leftOpen = close;
    },
  );
});

test('a read past its deadline says what to do, and offers no switch', async ({ page }) => {
  test.setTimeout(120_000);
  await closing(
    async (own) => {
      const rig = await occupied(own, page, ['"timeout_ms":300000', '"timeout_ms":8000']);
      await readOnly(page).click();
      await editor(page).click();
      await paste(page, 'RETURN 1 AS v');
      await page.getByRole('button', { name: 'Run', exact: true }).click();
      const card = page.getByRole('article');
      await expect(card.getByRole('heading')).toHaveText('Time limit reached', { timeout: 30_000 });
      await expect(card.locator('p')).toHaveText([
        'The server ended the answer at the 8 s time limit.',
        'The console asks for up to 5 minutes. Narrow the statement or add a LIMIT.',
      ]);
      expect(rig.between.replaced()).toBe(1);
      await readOnly(page).click();
      await expect(offered(page)).toHaveCount(0);
      expect([rig.served.violations, rig.errors]).toEqual([[], []]);
    },
    (close) => {
      leftOpen = close;
    },
  );
});
