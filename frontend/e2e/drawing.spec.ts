/**
 * What the reader does to the places of a drawing: a node is dragged, or moved and chosen by keys,
 * and keeps its place; the drawing is fitted, and reset.
 */
import { expect, type Page } from '@playwright/test';
import {
  all,
  app,
  button,
  card,
  circles,
  drawn,
  heading,
  inWindow,
  isAt,
  type Point,
  stage,
  still,
  take,
} from './drawing.ts';

const BY: Point = { x: 60, y: 90 };
const plus = (a: Point, b: Point) => ({ x: a.x + b.x, y: a.y + b.y });
/** Down or up, whichever keeps the node in the drawing. */
async function inward(page: Page, at: Point): Promise<Point> {
  const height = (await stage(page).boundingBox())?.height ?? 0;
  return { x: BY.x, y: at.y < height / 2 ? BY.y : -BY.y };
}

app('a drag moves one node; a shorter one chooses it', async ({ page, app: _ }) => {
  await drawn(page);
  const first = await all(page);
  await expect(heading(page)).toHaveText('Overview');
  await expect(button(page, 'Reset the drawing')).toHaveAttribute('aria-disabled', 'true');

  // Three pixels are a press.
  await take(page, 'Ada', { x: 3, y: 0 });
  await page.mouse.up();
  await expect(heading(page)).toHaveText('Ada');
  await isAt(page, 'Ada', first.Ada);
  await expect(button(page, 'Reset the drawing')).toHaveAttribute('aria-disabled', 'true');

  // A drag chooses nothing, and moves neither the view nor another node.
  const by = await inward(page, first.Turin);
  await take(page, 'Turin', by);
  await page.mouse.up();
  await isAt(page, 'Turin', plus(first.Turin, by));
  await isAt(page, 'Ada', first.Ada);
  await isAt(page, 'Rex', first.Rex);
  await expect(heading(page)).toHaveText('Ada');
  await expect(button(page, 'Reset the drawing')).toHaveAttribute('aria-disabled', 'false');
});

app('Escape or a lost pointer ends a drag', async ({ page, app: _ }) => {
  await drawn(page);
  const first = await all(page);
  await take(page, 'Turin', { x: 0, y: 0 });
  await page.mouse.up();
  await expect(heading(page)).toHaveText('Turin');

  const by = await inward(page, first.Ada);
  const held = await take(page, 'Ada', by);
  await isAt(page, 'Ada', plus(first.Ada, by));
  await page.keyboard.press('Escape');
  await isAt(page, 'Ada', first.Ada);
  // Let go of: the pointer, still down, takes it no more. The choice stays, Escape was the drag's.
  await page.mouse.move(held.x + 30, held.y);
  await isAt(page, 'Ada', first.Ada);
  await page.mouse.up();
  await expect(heading(page)).toHaveText('Turin');
  await expect(button(page, 'Reset the drawing')).toHaveAttribute('aria-disabled', 'true');

  // Taken from the drawing, the pointer leaves the node where it got to.
  const again = await take(page, 'Ada', by);
  await stage(page).evaluate((element) => element.releasePointerCapture(1));
  await page.mouse.move(again.x + 40, again.y);
  await page.mouse.move(again.x + 80, again.y);
  await isAt(page, 'Ada', plus(first.Ada, by));
  await page.mouse.up();
});

app.describe('by touch', () => {
  app.use({ hasTouch: true });

  app('a finger drags after eight pixels, and a second ends it', async ({ page, app: _ }) => {
    await drawn(page);
    const first = await all(page);
    const session = await page.context().newCDPSession(page);
    const touch = (type: 'touchStart' | 'touchMove' | 'touchEnd', ...points: Point[]) =>
      session.send('Input.dispatchTouchEvent', {
        type,
        touchPoints: points.map((at, id) => ({ ...at, id })),
      });

    const ada = await inWindow(page, first.Ada);
    await touch('touchStart', ada);
    await touch('touchMove', plus(ada, { x: 6, y: 0 }));
    await touch('touchEnd');
    await expect(heading(page)).toHaveText('Ada');
    await isAt(page, 'Ada', first.Ada);

    const by = await inward(page, first.Turin);
    const turin = await inWindow(page, first.Turin);
    const moved = plus(turin, by);
    await touch('touchStart', turin);
    await touch('touchMove', moved);
    await isAt(page, 'Turin', plus(first.Turin, by));
    const other = plus(moved, { x: 80, y: 0 });
    await touch('touchStart', moved, other);
    await touch('touchMove', plus(moved, { x: 40, y: 0 }), plus(other, { x: 40, y: 0 }));
    await touch('touchEnd');
    await expect(heading(page)).toHaveText('Ada');
    // The two fingers may move the view; the node is as far from the others as it was let go.
    const after = await all(page);
    expect(after.Turin.x - after.Rex.x).toBeCloseTo(first.Turin.x + by.x - first.Rex.x, -1);
    expect(after.Turin.y - after.Rex.y).toBeCloseTo(first.Turin.y + by.y - first.Rex.y, -1);
  });

  app('a finger that rests asks for the menu and drags nothing', async ({ page, app: _ }) => {
    await drawn(page);
    const first = await all(page);
    const session = await page.context().newCDPSession(page);
    const ada = await inWindow(page, first.Ada);
    await session.send('Input.dispatchTouchEvent', { type: 'touchStart', touchPoints: [ada] });
    await expect(page.getByRole('menu', { name: 'Node' })).toBeVisible();
    await session.send('Input.dispatchTouchEvent', {
      type: 'touchMove',
      touchPoints: [plus(ada, await inward(page, first.Ada))],
    });
    await session.send('Input.dispatchTouchEvent', { type: 'touchEnd', touchPoints: [] });
    // Closed, so that the menu does not lie over the circle.
    await page.keyboard.press('Escape');
    await expect(page.getByRole('menu')).toHaveCount(0);
    await isAt(page, 'Ada', first.Ada);
    // Its lifting was not also a press.
    await expect(heading(page)).toHaveText('Overview');
  });
});

app('a node keeps its place, and Reset gives it back', async ({ page, app: _ }) => {
  await drawn(page);
  const first = await all(page);
  const by = await inward(page, first.Ada);
  const there = plus(first.Ada, by);
  await take(page, 'Ada', by);
  await page.mouse.up();
  await isAt(page, 'Ada', there);

  await card(page).getByRole('tab', { name: 'Table' }).click();
  await card(page).getByRole('tab', { name: 'Graph' }).click();
  await still(page);
  await isAt(page, 'Ada', there);
  await card(page)
    .getByRole('button', { name: /^Fold result/ })
    .click();
  await card(page)
    .getByRole('button', { name: /^Unfold result/ })
    .click();
  await still(page);
  await isAt(page, 'Ada', there);

  // A drawing that is given up and made again has it too.
  await stage(page)
    .locator('canvas')
    .evaluateAll((all) => {
      for (const canvas of all as HTMLCanvasElement[]) {
        canvas.getContext('webgl2')?.getExtension('WEBGL_lose_context')?.loseContext();
      }
    });
  await button(page, 'Draw again').click();
  await still(page);
  await stage(page).scrollIntoViewIfNeeded();
  await isAt(page, 'Ada', there);

  // The panel and the full window give the drawing another box: the others are spread for it, and
  // back in the first box every node is where it was.
  const width = async () => (await stage(page).boundingBox())?.width ?? 0;
  const narrow = await width();
  await button(page, 'Close details').click();
  await expect.poll(width).toBeGreaterThan(narrow);
  await button(page, 'Show details').click();
  await expect.poll(width).toBe(narrow);
  await isAt(page, 'Ada', there);
  await button(page, 'Fill the window').click();
  await expect.poll(width).toBeGreaterThan(narrow);
  await button(page, 'Leave the full window').click();
  await expect.poll(width).toBe(narrow);
  await stage(page).scrollIntoViewIfNeeded();
  await isAt(page, 'Ada', there);

  // Reset: places, what was hidden, the choice and the view. A closed panel stays closed.
  await take(page, 'Rex', { x: 0, y: 0 });
  await page.mouse.up();
  await expect(heading(page)).toHaveText('Rex');
  await stage(page).focus();
  await page.keyboard.press('Delete');
  await expect(card(page).locator('.graph-hidden')).toContainText('1 hidden');
  await button(page, 'Zoom out').click();
  await button(page, 'Close details').click();
  await expect.poll(width).toBeGreaterThan(narrow);
  await button(page, 'Reset the drawing').click();
  await expect(card(page).locator('.graph-hidden')).toHaveCount(0);
  await expect(button(page, 'Reset the drawing')).toHaveAttribute('aria-disabled', 'true');
  await expect(button(page, 'Fit to view')).toHaveAttribute('aria-disabled', 'true');
  await expect(card(page).locator('.graph-panel')).toHaveCount(0);
  await button(page, 'Show details').click();
  await expect(heading(page)).toHaveText('Overview');
  await expect.poll(width).toBe(narrow);
  await isAt(page, 'Ada', first.Ada);
  await isAt(page, 'Rex', first.Rex);
});

app('Fit comes on for a node dragged out of sight', async ({ page, app: _ }) => {
  await drawn(page);
  const fit = button(page, 'Fit to view');
  await expect(fit).toHaveAttribute('aria-disabled', 'true');
  const first = await all(page);
  // Moved within the box, the whole graph is still in view.
  await take(page, 'Ada', await inward(page, first.Ada));
  await page.mouse.up();
  await expect(button(page, 'Reset the drawing')).toHaveAttribute('aria-disabled', 'false');
  await expect(fit).toHaveAttribute('aria-disabled', 'true');

  const box = await stage(page).boundingBox();
  const here = await inWindow(page, (await all(page)).Ada);
  if (!box) throw new Error('no drawing');
  await page.mouse.move(here.x, here.y);
  await page.mouse.down();
  await page.mouse.move(box.x - 60, here.y, { steps: 4 });
  await page.mouse.up();
  await expect(fit).toHaveAttribute('aria-disabled', 'false');
  await fit.click();
  await expect(fit).toHaveAttribute('aria-disabled', 'true');
  await all(page);
});

app('keys step through the nodes and move the chosen one', async ({ page, app: _ }) => {
  await drawn(page);
  await page.evaluate(() => {
    addEventListener('keydown', (event) => {
      Object.assign(window, { taken: event.defaultPrevented });
    });
  });
  const press = async (key: string) => {
    await page.keyboard.press(key);
    return page.evaluate(() => (window as never as { taken: boolean }).taken);
  };
  await stage(page).focus();
  const first = await all(page);
  // With no node chosen the browser keeps them.
  expect(await press('Alt+ArrowLeft')).toBe(false);
  for (const [key, name] of [
    ['Enter', 'Ada'],
    ['Enter', 'Turin'],
    ['Enter', 'Rex'],
    ['Enter', 'Ada'],
    ['Shift+Enter', 'Rex'],
    ['Shift+Enter', 'Turin'],
  ] as const) {
    await page.keyboard.press(key);
    await expect(heading(page)).toHaveText(name);
  }

  const inside = first.Turin.y < ((await stage(page).boundingBox())?.height ?? 0) / 2;
  const down = inside ? 'ArrowDown' : 'ArrowUp';
  const sign = inside ? 1 : -1;
  expect(await press('Alt+ArrowLeft')).toBe(true);
  await isAt(page, 'Turin', plus(first.Turin, { x: -8, y: 0 }));
  expect(await press(`Alt+Shift+${down}`)).toBe(true);
  await isAt(page, 'Turin', plus(first.Turin, { x: -8, y: 32 * sign }));
  await isAt(page, 'Ada', first.Ada);

  // Off the drawing they are the browser's again, and move nothing.
  await button(page, 'Zoom in').focus();
  expect(await press('Alt+ArrowLeft')).toBe(false);
  await isAt(page, 'Turin', plus(first.Turin, { x: -8, y: 32 * sign }));

  await stage(page).focus();
  await page.keyboard.press('Escape');
  await expect(heading(page)).toHaveText('Overview');
  // Zoomed far in, a step brings the node it comes to into sight.
  for (let time = 0; time < 5; time++) await page.keyboard.press('+');
  for (const name of ['Ada', 'Turin', 'Rex'] as const) {
    await page.keyboard.press('Enter');
    await expect(heading(page)).toHaveText(name);
    await expect.poll(async () => (await circles(page))[name], name).toBeDefined();
  }
});
