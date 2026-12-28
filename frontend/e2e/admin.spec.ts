/** Admin over the console: what stays of the console, and what Admin keeps to itself. */
import { expect, type Page } from '@playwright/test';
import { adminNav, heading, rail, refresh, said, test } from './admin-page.ts';
import { editor, lines, paste } from './editor-page.ts';

const console_ = (page: Page) => page.locator('.shell > main:not(.admin-page)');

test('the console stays as it was under Admin, out of reach', async ({ page, app }) => {
  await editor(page).click();
  await paste(page, 'RETURN 1 AS first');
  app.between.set('hold');
  await page.getByRole('button', { name: 'Run', exact: true }).click();
  await expect.poll(app.between.held).toBe(1);

  await rail(page, 'Admin').click();
  await expect(heading(page, 'Overview')).toBeFocused();
  await expect(console_(page)).toHaveAttribute('inert', '');
  await expect(editor(page)).toBeHidden();
  for (let press = 0; press < 20; press += 1) {
    await page.keyboard.press('Tab');
    expect(await console_(page).evaluate((main) => main.contains(document.activeElement))).toBe(
      false,
    );
  }
  // The run goes on, and its answer is taken while the console is away.
  app.between.set('pass');
  app.between.release();
  await expect(console_(page).locator('article')).toContainText('Complete');

  await rail(page, 'History').click();
  await expect(console_(page)).not.toHaveAttribute('inert');
  expect(await lines(page)).toBe('RETURN 1 AS first');
  expect(app.sent).toHaveLength(1);
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+z');
  // The paste is still there to be taken back.
  await expect(page.locator('.cm-placeholder')).toBeVisible();
});

/** All that a page could keep where another could find it. */
const kept = (page: Page) =>
  page.evaluate(() => ({
    address: window.location.href,
    title: document.title,
    local: { ...window.localStorage },
    session: { ...window.sessionStorage },
    steps: window.history.length,
  }));

test('takes the focus to each page, and keeps nothing of it', async ({ page, app: _ }) => {
  const before = await kept(page);
  await rail(page, 'Admin').click();
  await expect(heading(page, 'Overview')).toBeFocused();
  await adminNav(page, 'Indexes').click();
  await expect(heading(page, 'Indexes')).toBeFocused();
  await adminNav(page, 'Overview').click();
  await expect(heading(page, 'Overview')).toBeFocused();
  await refresh(page).click();
  await expect(said(page)).toHaveText(/^Read at /);
  expect(await kept(page)).toEqual(before);
});
