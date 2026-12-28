/** A drawing that fills the window: the rest is inert meanwhile, and is always freed again. */
import { expect, type Locator, type Page } from '@playwright/test';
import { app, card, choose, draw, heading, stage, WIDE } from './graph-parts.ts';

const fill = (card: Locator) => card.getByRole('button', { name: /^Fill the window: result/ });
const leave = (card: Locator) => card.getByRole('button', { name: /^Leave the full window/ });
const full = (page: Page) => page.getByRole('dialog', { name: 'Graph of result 1' });
const inert = (page: Page) => page.locator('[inert]');
/** Presses what the reader cannot reach, as the page itself still may. */
const act = (page: Page, button: string) => page.locator(button).dispatchEvent('click');

app('the rest takes no focus until the full window is left', async ({ page }) => {
  await page.setViewportSize(WIDE);
  const card = await draw(page);
  await expect(inert(page)).toHaveCount(0);
  await fill(card).press('Enter');
  await expect(full(page)).toBeVisible();
  await expect(page.getByRole('button', { name: 'Run', exact: true })).not.toBeFocused();
  // Round all the stops of the page, and not once out of the drawing.
  for (let stop = 0; stop < 20; stop++) {
    await page.keyboard.press('Tab');
    const inside = await page.evaluate(
      () => document.activeElement === document.body || !!document.activeElement?.closest('.graph'),
    );
    expect(inside, `after ${stop + 1} presses`).toBe(true);
  }
  await leave(card).press('Enter');
  await expect(full(page)).toHaveCount(0);
  await expect(inert(page)).toHaveCount(0);
  await expect(fill(card)).toBeFocused();
});

app('Escape closes the menu, then gives up the choice, then leaves', async ({ page }) => {
  await page.setViewportSize(WIDE);
  const card = await draw(page);
  await choose(card);
  await fill(card).click();
  await stage(card).focus();
  await stage(card).press('Delete');
  // What is hidden is said, and undone, in the line at the top.
  await expect(card.locator('.graph-top')).toContainText('1 hidden');
  await choose(card);
  await stage(card).press('Shift+F10');
  await expect(page.getByRole('menu')).toBeVisible();
  await page.keyboard.press('Escape');
  await expect(page.getByRole('menu')).toHaveCount(0);
  await expect(full(page)).toBeVisible();
  await expect(heading(card)).toHaveText('Bob');
  await page.keyboard.press('Escape');
  await expect(heading(card)).toHaveText('Overview');
  await expect(full(page)).toBeVisible();
  await page.keyboard.press('Escape');
  await expect(full(page)).toHaveCount(0);
  await expect(inert(page)).toHaveCount(0);
  await expect(card.locator('.graph-hidden')).toContainText('1 hidden');
});

app('leaving by Escape from the drawing gives the focus to the button', async ({ page }) => {
  await page.setViewportSize(WIDE);
  const card = await draw(page);
  await fill(card).click();
  await stage(card).focus();
  await page.keyboard.press('Escape');
  await expect(full(page)).toHaveCount(0);
  await expect(fill(card)).toBeFocused();
});

app('a new run, another view and a closed card each free the rest', async ({ page }) => {
  await page.setViewportSize(WIDE);
  const first = await draw(page);
  const freed = async () => {
    await expect(full(page)).toHaveCount(0);
    await expect(inert(page)).toHaveCount(0);
  };
  const filled = async () => {
    await fill(first).click();
    await expect(inert(page)).not.toHaveCount(0);
  };

  await filled();
  await act(page, 'button.btn.run');
  await expect(card(page, 2)).toBeAttached();
  await freed();

  await filled();
  await first.getByRole('tab', { name: 'Table' }).dispatchEvent('click');
  await expect(first.locator('.graph')).toHaveCount(0);
  await freed();
  await first.getByRole('tab', { name: 'Graph' }).click();

  await filled();
  await act(page, 'button[aria-label="Close result 1"]');
  await expect(first).toHaveCount(0);
  await freed();
});

app('a small window keeps the way out in sight', async ({ page }) => {
  const card = await draw(page);
  await page.setViewportSize({ width: 320, height: 256 });
  await fill(card).click();
  await expect(leave(card)).toBeInViewport({ ratio: 1 });
  await leave(card).click();
  await expect(inert(page)).toHaveCount(0);
});
