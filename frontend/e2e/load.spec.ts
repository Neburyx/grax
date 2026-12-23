import { expect } from '@playwright/test';
import { loadPage, test } from './served.ts';

test('the page loads under the policy and asks for its two files only', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  await expect(page.locator('#handle')).toHaveText(/^[A-Za-z0-9_-]{21}[AQgw]$/);
  await asked();
});
