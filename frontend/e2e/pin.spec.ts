/** Pinned results. */
import { expect } from '@playwright/test';
import { test } from './editor-page.ts';

test('a page with no result offers no pin', async ({ page, app: _ }) => {
  await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
  await expect(page.getByRole('button', { name: /^(Pin|Unpin)/ })).toHaveCount(0);
});
