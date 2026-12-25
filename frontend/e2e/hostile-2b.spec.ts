/** What feeds and keeps statements, against text that would be markup. */
import { expect } from '@playwright/test';
import { test } from './editor-page.ts';

test('the drawers add no link and break no rule of the policy', async ({ page, app }) => {
  for (const name of ['Schema', 'History', 'Saved']) {
    await page.getByRole('button', { name, exact: true }).click();
    await expect(page.getByRole('complementary', { name })).toBeVisible();
    await expect(page.getByRole('link')).toHaveCount(0);
  }
  expect(app.violations).toEqual([]);
});
