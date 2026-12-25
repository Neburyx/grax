/** Clearing what the page keeps. */
import { expect } from '@playwright/test';
import { test } from './editor-page.ts';

test('nothing offers to clear while no drawer is open', async ({ page, app: _ }) => {
  await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
  await expect(page.getByRole('button', { name: /^Clear local data/ })).toHaveCount(0);
});
