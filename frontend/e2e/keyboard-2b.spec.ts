/** The controls that feed and keep statements, by keyboard. */
import { expect } from '@playwright/test';
import { test } from './editor-page.ts';

test('a drawer is opened and left by keys, and the focus comes back', async ({ page, app: _ }) => {
  const drawers = page.getByRole('complementary');
  for (const name of ['Schema', 'History', 'Saved']) {
    const opener = page.getByRole('button', { name, exact: true });
    const close = page.getByRole('button', { name: `Close ${name}` });
    await opener.press('Enter');
    await expect(drawers).toBeFocused();
    await expect(drawers).toHaveCSS('outline-style', 'solid');
    await page.keyboard.press('Escape');
    await expect(drawers).toHaveCount(0);
    await expect(opener).toBeFocused();

    await page.keyboard.press('Space');
    await page.keyboard.press('Tab');
    await expect(close).toBeFocused();
    await page.keyboard.press('Enter');
    await expect(drawers).toHaveCount(0);
    await expect(opener).toBeFocused();
  }
  // Held, `Enter` opens it once.
  const schema = page.getByRole('button', { name: 'Schema', exact: true });
  await schema.focus();
  await page.keyboard.down('Enter');
  await schema.focus();
  await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(drawers).toHaveCount(1);
});
