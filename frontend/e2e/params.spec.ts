/** A statement's parameters. */
import { expect } from '@playwright/test';
import { test } from './editor-page.ts';

test('no parameter is asked for at load', async ({ page, app: _ }) => {
  await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
  await expect(page.getByRole('table')).toHaveCount(0);
});
