/** What the editor offers while a statement is typed. */
import { expect } from '@playwright/test';
import { editor, lines, test } from './editor-page.ts';

test('`Enter` breaks the line where nothing is offered', async ({ page, app: _ }) => {
  await editor(page).click();
  await page.keyboard.type('RETURN');
  await page.keyboard.press('Enter');
  await page.keyboard.type('1');
  expect(await lines(page)).toBe('RETURN\n1');
});
