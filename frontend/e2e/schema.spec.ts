/** The schema's drawer. */
import { expect } from '@playwright/test';
import { test } from './editor-page.ts';

test('the rail opens the drawer of Schema, by its name', async ({ page, app: _ }) => {
  const opener = page.getByRole('button', { name: 'Schema', exact: true });
  await opener.click();
  await expect(page.getByRole('complementary', { name: 'Schema' })).toBeFocused();
  await expect(opener).toHaveAttribute('aria-expanded', 'true');
});
