/** The panel beside a drawing: its states, its focus, and the database's text in it. */
import { expect } from '@playwright/test';
import {
  app,
  choose,
  draw,
  HOSTILE,
  heading,
  LONG,
  NARROW,
  panel,
  stage,
  WIDE,
} from './graph-parts.ts';

app('a wide card opens on the overview, and keys choose and give up a node', async ({ page }) => {
  await page.setViewportSize(WIDE);
  const card = await draw(page);
  await expect(heading(card)).toHaveText('Overview');
  await expect(panel(card).getByRole('button', { name: 'Style Person (3)' })).toBeVisible();
  await expect(panel(card).getByRole('button', { name: 'Style KNOWS (3)' })).toBeVisible();

  await choose(card);
  await expect(heading(card)).toHaveText('Ada');
  await expect(panel(card)).toContainText('private-town');
  await choose(card);
  await expect(heading(card)).toHaveText('Bob');
  await stage(card).press('Shift+Enter');
  await expect(heading(card)).toHaveText('Ada');
  await stage(card).press('Escape');
  await expect(heading(card)).toHaveText('Overview');

  // Escape in the panel itself gives the focus to the drawing, its button being gone.
  await choose(card);
  await panel(card).getByRole('button', { name: 'More for the chosen one: result 1' }).focus();
  await page.keyboard.press('Escape');
  await expect(heading(card)).toHaveText('Overview');
  await expect(stage(card)).toBeFocused();
});

app('a narrow card opens the panel when asked, and hands the focus on', async ({ page }) => {
  await page.setViewportSize(NARROW);
  const card = await draw(page);
  await expect(panel(card)).toHaveCount(0);
  await expect(card.getByRole('list', { name: 'Labels in the drawing of result 1' })).toBeVisible();

  const details = card.getByRole('button', { name: 'Show details: result 1' });
  await details.press('Enter');
  await expect(panel(card)).toBeFocused();
  await panel(card).getByRole('button', { name: 'Close details: result 1' }).press('Enter');
  await expect(panel(card)).toHaveCount(0);
  await expect(details).toBeFocused();

  // Choosing opens it, and leaves the focus on the drawing.
  await choose(card);
  await expect(heading(card)).toHaveText('Ada');
  await expect(stage(card)).toBeFocused();
});

app(
  'text of the database is only text, and the whole of a long value can be seen',
  async ({ page }) => {
    await page.setViewportSize(WIDE);
    const card = await draw(page, 'hostile');
    await choose(card);
    await expect(heading(card)).toContainText('<img src=x');
    await expect(card.locator('img')).toHaveCount(0);
    expect(await panel(card).textContent()).not.toContain(HOSTILE.at(-1));
    await expect(panel(card)).not.toContainText('-end');

    const whole = panel(card)
      .getByRole('button', { name: /^Show whole: <img/ })
      .last();
    await whole.press('Enter');
    await expect(panel(card)).toContainText(LONG.slice(-20));
    // Escape closes that view alone: the node stays chosen.
    await page.keyboard.press('Escape');
    await expect(panel(card)).not.toContainText('-end');
    await expect(whole).toBeFocused();
    await expect(heading(card)).toContainText('<img src=x');
  },
);
