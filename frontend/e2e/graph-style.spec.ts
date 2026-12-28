/** The panel at a chip, in which the reader says how a label's nodes look. */
import { expect, type Locator, type Page } from '@playwright/test';
import { app, card, draw, NARROW, WIDE } from './graph-parts.ts';

const chip = (card: Locator, name = 'Person') =>
  card.getByRole('button', { name: new RegExp(`^Style ${name} `) });
const dialog = (page: Page, name = 'Person') =>
  page.getByRole('dialog', { name: `Style ${name}`, exact: true });
const radio = (page: Page, name: string) => dialog(page).getByRole('radio', { name, exact: true });
const tint = (card: Locator) =>
  chip(card).evaluate((element) => (element as HTMLElement).style.backgroundColor);
const stored = (page: Page) => page.evaluate(() => localStorage.getItem('styles'));

app('it opens at its chip, holds the focus and closes back to it', async ({ page }) => {
  await page.setViewportSize(NARROW);
  const card = await draw(page);
  await chip(card).press('Enter');
  await expect(radio(page, 'Automatic (name)')).toBeFocused();
  // Round the panel by Tab, never out of it.
  for (let stop = 0; stop < 6; stop++) {
    await page.keyboard.press(stop < 3 ? 'Tab' : 'Shift+Tab');
    await expect(dialog(page).locator(':focus')).toHaveCount(1);
  }
  await page.keyboard.press('Escape');
  await expect(dialog(page)).toHaveCount(0);
  await expect(chip(card)).toBeFocused();

  await chip(card).click();
  await expect(dialog(page)).toBeVisible();
  await chip(card).click();
  await expect(dialog(page)).toHaveCount(0);

  await chip(card).click();
  await card.getByRole('group', { name: 'Statement of result 1' }).click();
  await expect(dialog(page)).toHaveCount(0);
  await expect(chip(card)).not.toBeFocused();
});

app('a choice holds in every drawing and after a reload, without any value', async ({ page }) => {
  await page.setViewportSize(WIDE);
  const first = await draw(page);
  const second = await draw(page, 'people', 2);
  await chip(first).click();
  await radio(page, 'town').check();
  await radio(page, 'Very large').check();
  await dialog(page).locator('input[type="color"]').fill('#123456');
  await expect(radio(page, 'Your own colour')).toBeChecked();
  await expect.poll(() => tint(first)).toBe('rgb(18, 52, 86)');
  await expect.poll(() => tint(second)).toBe('rgb(18, 52, 86)');
  // The name of the property is kept, and nothing that the database holds in it.
  expect(await stored(page)).toContain('p:town');
  expect(await stored(page)).not.toContain('private-town');

  await page.reload();
  await expect(page.locator('html[data-ready]')).toHaveCount(1);
  const again = await draw(page);
  expect(await tint(again)).toBe('rgb(18, 52, 86)');
  await chip(again).click();
  await expect(radio(page, 'town')).toBeChecked();
  await expect(radio(page, 'Very large')).toBeChecked();

  await dialog(page).getByRole('button', { name: 'Back to standard' }).click();
  await expect(radio(page, 'Automatic (name)')).toBeChecked();
  await expect(radio(page, 'Standard colour')).toBeChecked();
  await expect(radio(page, 'Standard')).toBeChecked();
  expect(await tint(again)).toBe('');
  expect(await stored(page)).not.toContain('Person');
  await expect(card(page)).toBeVisible();
});
