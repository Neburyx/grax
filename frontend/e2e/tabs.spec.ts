/** The tabs of a result's card: which views it is given, and how one is chosen. */
import { expect, type Page } from '@playwright/test';
import { test } from './app-page.ts';
import { editor, paste } from './editor-page.ts';

async function run(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
  await expect(page.getByRole('article').first().getByRole('heading')).toHaveText('Complete');
}
const tabs = (page: Page) => page.getByRole('tablist', { name: 'View of result 1' });
const tab = (page: Page, name: string) => tabs(page).getByRole('tab', { name });

test('a plan has its tree first, then its JSON, and the one chosen stays', async ({
  page,
  app: _,
}) => {
  await run(page, 'EXPLAIN RETURN 1');
  await expect(tabs(page).getByRole('tab')).toHaveText(['Plan', 'JSON']);
  const plan = page.getByRole('region', { name: 'Plan of result 1' });
  const json = page.getByRole('region', { name: 'Result 1 as JSON' });
  await expect(tab(page, 'Plan')).toHaveAttribute('aria-selected', 'true');
  await expect(plan).toBeVisible();
  await expect(json).toHaveCount(0);
  await expect(page.getByRole('tabpanel', { name: 'Plan' })).toBeVisible();

  // Left of the first is the last, and right of the last the first.
  await tab(page, 'Plan').focus();
  await page.keyboard.press('ArrowLeft');
  await expect(tab(page, 'JSON')).toBeFocused();
  await expect(tab(page, 'JSON')).toHaveAttribute('aria-selected', 'true');
  await expect(json).toBeVisible();
  await expect(plan).toHaveCount(0);
  await page.keyboard.press('ArrowRight');
  await expect(tab(page, 'Plan')).toBeFocused();
  await expect(plan).toBeVisible();

  await tab(page, 'JSON').click();
  await page.getByRole('button', { name: 'Fold result 1' }).click();
  await expect(tabs(page)).toHaveCount(0);
  await page.getByRole('button', { name: 'Unfold result 1' }).click();
  await expect(tab(page, 'JSON')).toHaveAttribute('aria-selected', 'true');
  await expect(json).toBeVisible();
});

test('rows with nothing to draw have the table first and no graph', async ({ page, app: _ }) => {
  await run(page, 'RETURN 1 AS v');
  await expect(tabs(page).getByRole('tab')).toHaveText(['Table', 'JSON']);
  await expect(tab(page, 'Table')).toHaveAttribute('aria-selected', 'true');
  await expect(page.getByRole('region', { name: 'Result 1 as a table' })).toBeVisible();
});
