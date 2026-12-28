/** The menu of a node, a line or the drawing, and what hiding leaves. */
import { expect, type Locator, type Page } from '@playwright/test';
import { app, choose, draw, heading, panel, stage, WIDE } from './graph-parts.ts';

const menu = (page: Page, name = 'Node') => page.getByRole('menu', { name, exact: true });
const item = (page: Page, name: string) =>
  page.getByRole('menuitem', { name: new RegExp(`^${name}`) });
/**
 * The menu of the chosen one, or of the drawing where nothing is chosen. Asked for after two
 * frames: a scroll that is still to be told of would close it again.
 */
async function ask(card: Locator) {
  await stage(card).focus();
  await stage(card).evaluate(
    () => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done))),
  );
  await stage(card).press('Shift+F10');
}
const names = (card: Locator) => card.getByRole('img', { name: /^Graph of/ });
const hidden = (card: Locator) => card.locator('.graph-hidden');

app('the menu is used by the keys and gives the focus back', async ({ page }) => {
  await page.setViewportSize(WIDE);
  const card = await draw(page);
  await choose(card);
  await ask(card);
  const items = menu(page).getByRole('menuitem');
  await expect(items.first()).toBeFocused();
  await page.keyboard.press('ArrowUp');
  await expect(items.last()).toBeFocused();
  await page.keyboard.press('ArrowDown');
  await expect(items.first()).toBeFocused();
  await page.keyboard.press('End');
  await expect(items.last()).toBeFocused();
  await page.keyboard.press('Home');
  await expect(items.first()).toBeFocused();
  for (const key of ['Escape', 'Tab']) {
    await page.keyboard.press(key);
    await expect(menu(page)).toHaveCount(0);
    await expect(stage(card)).toBeFocused();
    // The node is still the chosen one: the key was the menu's alone.
    await expect(heading(card)).toHaveText('Ada');
    await ask(card);
  }
  // A press elsewhere closes it, and takes the focus where it was.
  await card.getByRole('group', { name: 'Statement of result 1' }).click();
  await expect(menu(page)).toHaveCount(0);
  await expect(stage(card)).not.toBeFocused();

  // A line's, and the drawing's, have their own entries; one that is off does nothing.
  await stage(card).press('Escape');
  await ask(card);
  await expect(menu(page, 'Drawing')).toBeVisible();
  await expect(item(page, 'Show all again')).toHaveAttribute('aria-disabled', 'true');
  await expect(item(page, 'Show all again')).toContainText('Nothing is hidden');
  await item(page, 'Show all again').press('Enter');
  await expect(menu(page, 'Drawing')).toBeVisible();
});

app('hiding, contracting and showing only change the drawing and its counts', async ({ page }) => {
  await page.setViewportSize(WIDE);
  const card = await draw(page);
  const drawing = names(card);
  const all = await drawing.getAttribute('aria-label');

  // Ada's leaf hangs on Ada alone.
  await choose(card);
  await ask(card);
  await item(page, 'Contract').click();
  await expect(hidden(card)).toContainText('1 hidden');
  await expect(heading(card)).toHaveText('Ada');
  await ask(card);
  await expect(item(page, 'Contract')).toHaveAttribute('aria-disabled', 'true');
  await page.keyboard.press('Escape');

  // `Delete` hides the chosen one, which is then not chosen.
  await stage(card).press('Delete');
  await expect(hidden(card)).toContainText('2 hidden');
  await expect(heading(card)).toHaveText('Overview');
  await expect(panel(card).getByRole('button', { name: 'Style Person (1 of 3)' })).toBeVisible();
  await expect(panel(card).getByRole('button', { name: 'Style KNOWS (1 of 3)' })).toBeVisible();
  // The result itself is whole.
  await expect(drawing).toHaveAccessibleName(all ?? '');

  // It lasts over another view, a fold and another run.
  await card.getByRole('tab', { name: 'Table' }).click();
  await card.getByRole('tab', { name: 'Graph' }).click();
  await expect(hidden(card)).toContainText('2 hidden');
  await card.getByRole('button', { name: 'Fold result 1' }).click();
  await card.getByRole('button', { name: 'Unfold result 1' }).click();
  await expect(hidden(card)).toContainText('2 hidden');
  const second = await draw(page, 'people', 2);
  await expect(hidden(second)).toHaveCount(0);
  await expect(hidden(card)).toContainText('2 hidden');

  await card.getByRole('button', { name: 'Show all: result 1' }).click();
  await expect(hidden(card)).toHaveCount(0);
  await expect(stage(card)).toBeFocused();

  // Only Bob and the two that Bob knows: the leaf goes.
  await choose(card, 2);
  await ask(card);
  await item(page, 'Show only this and its neighbours').click();
  await expect(hidden(card)).toContainText('1 hidden');
});

app('with everything hidden the drawing says so and can be had again', async ({ page }) => {
  await page.setViewportSize(WIDE);
  const card = await draw(page);
  for (let left = 4; left > 0; left--) {
    await choose(card);
    await stage(card).press('Delete');
  }
  await expect(card.getByText('Everything is hidden.')).toBeVisible();
  // With nothing left to step through, `Enter` does nothing.
  await choose(card);
  await expect(heading(card)).toHaveText('Overview');
  await card.locator('.graph-rest').getByRole('button', { name: 'Show all' }).click();
  await expect(card.getByText('Everything is hidden.')).toHaveCount(0);
  await expect(hidden(card)).toHaveCount(0);
  await expect(stage(card)).toBeFocused();
});

app('the id and the properties are copied, and a refusal is said', async ({ page, context }) => {
  await context.grantPermissions(['clipboard-read', 'clipboard-write']);
  await page.setViewportSize(WIDE);
  const card = await draw(page);
  await choose(card);
  const copied = () => page.evaluate(() => navigator.clipboard.readText());
  const said = (text: string) => card.getByRole('status').filter({ hasText: text });
  await ask(card);
  await item(page, 'Copy id').click();
  await expect(said('Copied the id.')).toHaveCount(1);
  expect(await copied()).toBe('1');
  await ask(card);
  await item(page, 'Copy properties').click();
  await expect(said('Copied the properties.')).toHaveCount(1);
  expect(JSON.parse(await copied())).toEqual({ name: 'Ada', town: 'private-town' });

  await page.evaluate(() => {
    navigator.clipboard.writeText = () => Promise.reject(new Error('refused'));
  });
  await ask(card);
  await item(page, 'Copy id').click();
  await expect(said('The browser did not allow copying.')).toBeVisible();
  await expect(stage(card)).toBeFocused();
});
