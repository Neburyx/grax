/** The saved statements. */
import { expect } from '@playwright/test';
import { test } from './editor-page.ts';

test('the rail opens the drawer of Saved, by its name', async ({ page, app: _ }) => {
  const opener = page.getByRole('button', { name: 'Saved', exact: true });
  await opener.click();
  await expect(page.getByRole('complementary', { name: 'Saved' })).toBeFocused();
  await expect(opener).toHaveAttribute('aria-expanded', 'true');
});
