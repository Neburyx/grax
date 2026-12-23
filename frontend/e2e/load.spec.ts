import { expect } from '@playwright/test';
import { loadPage, test } from './served.ts';

test('the page loads under the policy and asks for its own files only', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  await expect(page.getByRole('button', { name: 'Run' })).toBeVisible();
  await asked();
});
