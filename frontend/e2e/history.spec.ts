/** The history of the statements run. */
import { expect } from '@playwright/test';
import { test } from './editor-page.ts';

test('the rail opens the drawer of History, by its name', async ({ page, app: _ }) => {
  const opener = page.getByRole('button', { name: 'History', exact: true });
  await opener.click();
  await expect(page.getByRole('complementary', { name: 'History' })).toBeFocused();
  await expect(opener).toHaveAttribute('aria-expanded', 'true');
});
