/** When the admin pages read by themselves, and what they say of it. */
import { expect, type Page } from '@playwright/test';
import { rail, refresh, said, test } from './admin-page.ts';

const READ = /^Read at \d\d:\d\d:\d\d$/;

/** How often the page has asked for health, which every read of the Overview does. */
function counted(page: Page) {
  let reads = 0;
  page.on('request', (request) => {
    if (new URL(request.url()).pathname === '/health') reads += 1;
  });
  return () => reads;
}

/** Moves the page's clock on, and says how many reads there were once all of it has been heard. */
async function after(page: Page, ms: number, reads: () => number) {
  await page.clock.runFor(ms);
  await page.evaluate(() => 0);
  return reads();
}

const shown = (page: Page, visible: boolean) =>
  page.evaluate(
    (state) => {
      Object.defineProperty(document, 'visibilityState', { configurable: true, get: () => state });
      if (state === 'hidden') document.dispatchEvent(new Event('visibilitychange'));
      else window.dispatchEvent(new Event('focus'));
    },
    visible ? 'visible' : 'hidden',
  );

test('reads only while Admin is open and the page is shown', async ({ page, app: _ }) => {
  const reads = counted(page);
  expect(await after(page, 60_000, reads)).toBe(0);
  await rail(page, 'Admin').click();
  await expect(said(page)).toHaveText(READ);
  expect(reads()).toBe(1);
  await page.clock.runFor(10_000);
  await expect.poll(reads).toBe(2);
  await expect(said(page)).toHaveText(READ);

  await shown(page, false);
  await expect(said(page)).toHaveText(/^Paused at [\d:]+ while the page is hidden$/);
  expect(await after(page, 60_000, reads)).toBe(2);
  // Asked for by hand, one read is made, and no other follows it.
  await refresh(page).click();
  await expect.poll(reads).toBe(3);
  expect(await after(page, 60_000, reads)).toBe(3);
  await shown(page, true);
  await expect.poll(reads).toBe(4);
  await expect(said(page)).toHaveText(READ);

  await rail(page, 'History').click();
  expect(await after(page, 60_000, reads)).toBe(4);
});

test('pauses when nobody uses it, and reads nothing for a stale page', async ({ page, app: _ }) => {
  const reads = counted(page);
  await rail(page, 'Admin').click();
  await expect(said(page)).toHaveText(READ);
  await page.clock.fastForward(300_000);
  await expect(said(page)).toHaveText(/^Paused at [\d:]+ after 5 minutes without input$/);
  const paused = reads();
  expect(await after(page, 30_000, reads)).toBe(paused);
  await page.mouse.move(400, 300);
  await expect.poll(reads).toBe(paused + 1);
  await expect(said(page)).toHaveText(READ);

  const other = { format_version: 4, code: 'UNSUPPORTED_VERSION', message: '' };
  await page.route('**/health', (route) => route.fulfill({ status: 400, json: other }));
  await refresh(page).click();
  await expect(page.getByRole('alert')).toHaveCount(1);
  await expect(page.getByRole('alert')).toContainText('Reload this page.');
  await expect(refresh(page)).toHaveAttribute('aria-disabled', 'true');
  const stale = reads();
  await refresh(page).click({ force: true });
  expect(await after(page, 60_000, reads)).toBe(stale);
});
