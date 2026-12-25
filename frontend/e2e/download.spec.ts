/** The download of a result. */
import { expect } from '@playwright/test';
import { test } from './editor-page.ts';

test('a page with no result offers no download', async ({ page, app: _ }) => {
  await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
  await expect(page.getByRole('button', { name: /^Download/ })).toHaveCount(0);
});
