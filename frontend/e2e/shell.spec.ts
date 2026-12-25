/** The frame around the console: the rail and its drawer. */
import { expect } from '@playwright/test';
import { test, token } from './editor-page.ts';

test('no drawer is open at load, and one at a time is open after', async ({ page, app: _ }) => {
  const drawers = page.getByRole('complementary');
  const rail = (name: string) => page.getByRole('button', { name, exact: true });
  const left = async () => (await page.getByRole('main').boundingBox())?.x;
  await expect(drawers).toHaveCount(0);
  const shut = await left();
  expect(shut).toBe(68);
  for (const name of ['Schema', 'History', 'Saved']) {
    await rail(name).click();
    await expect(drawers).toHaveCount(1);
    await expect(drawers).toHaveAccessibleName(name);
    // Also when it takes another's place.
    await expect(drawers).toBeFocused();
    await expect(rail(name)).toHaveCSS('color', await token(page, '--accent-text'));
    await expect(rail(name)).toHaveCSS('background-color', await token(page, '--accent-soft'));
    await expect(page.locator('[aria-expanded="true"]')).toHaveText(name);
    // Beside the rail, and the page moved over to make room.
    expect((await drawers.boundingBox())?.x).toBe(68);
    expect(await left()).toBe(348);
  }
  await rail('Saved').click();
  await expect(drawers).toHaveCount(0);
  expect(await left()).toBe(shut);
  // The second click of a pair leaves it open.
  await rail('Saved').dblclick();
  await expect(drawers).toHaveCount(1);
});

test('in a narrow window the drawer lies over the page', async ({ page, app: _ }) => {
  await page.setViewportSize({ width: 800, height: 700 });
  const main = () => page.getByRole('main').boundingBox();
  const shut = await main();
  expect(shut?.x).toBe(60);
  await page.getByRole('button', { name: 'History', exact: true }).click();
  const drawer = page.getByRole('complementary', { name: 'History' });
  expect(await drawer.boundingBox()).toMatchObject({ x: 60, y: 0, width: 290, height: 700 });
  expect(await main()).toEqual(shut);
  // It is what is drawn there, over the editor.
  expect(await drawer.evaluate((box) => box.contains(document.elementFromPoint(200, 40)))).toBe(
    true,
  );
});

test('the drawer’s name and Close stay in sight', async ({ page, app: _ }) => {
  await page.getByRole('button', { name: 'Saved', exact: true }).click();
  const drawer = page.getByRole('complementary', { name: 'Saved' });
  await drawer.evaluate((box) => {
    for (let line = 0; line < 100; line++) box.appendChild(document.createElement('p')).append('x');
    box.scrollTo(0, box.scrollHeight);
  });
  expect(await drawer.evaluate((box) => box.scrollTop)).toBeGreaterThan(500);
  await expect(drawer.getByRole('heading')).toBeInViewport();
  await expect(drawer.getByRole('button', { name: 'Close Saved' })).toBeInViewport();
});
