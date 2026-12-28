/** Pinned results, against a database server. */
import { randomBytes, randomUUID } from 'node:crypto';
import { encodeQueryHandle, encodeRequest } from '@grax/wire';
import { expect, type Page } from '@playwright/test';
import { test } from './app-page.ts';
import { editor, paste, readable, token } from './editor-page.ts';

const run = (page: Page) => page.getByRole('button', { name: 'Run', exact: true });
const cards = (page: Page) => page.getByRole('article');
const card = (page: Page, result: number) =>
  page.getByRole('article', { name: new RegExp(`^Result ${result},`) });
const button = (page: Page, name: string) => page.getByRole('button', { name, exact: true });
const pin = (page: Page, result: number) => button(page, `Pin result ${result}`);
const unpin = (page: Page, result: number) => button(page, `Unpin result ${result}`);
/** The numbers of the results, as the feed lists them. */
const order = (page: Page) =>
  cards(page).evaluateAll((all) =>
    all.map((each) => Number(/^Result (\d+),/.exec(each.ariaLabel ?? '')?.[1])),
  );

/** Puts the statement in the place of whatever the editor holds. */
async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
}

/** Runs what the editor holds, until there is a result of this number that has ended. */
async function send(page: Page, result: number) {
  await expect(run(page)).toHaveAttribute('aria-disabled', 'false');
  await run(page).click();
  await expect(card(page, result).getByRole('button', { name: /^Close result/ })).toBeVisible();
}

/** A label of this case's own, with so many nodes, made past the page. */
async function fill(database: string, count: number) {
  const name = `L${randomUUID().replaceAll('-', '')}`;
  const answer = await fetch(`${database}/query`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: encodeRequest({
      queryHandle: encodeQueryHandle(randomBytes(16)),
      statement: `CREATE ${Array(count).fill(`(:${name})`)}`,
      mode: 'auto',
      params: undefined,
      requestedDeadline: null,
    }),
  });
  expect(await answer.text()).toContain('"kind":"write"');
  return name;
}

test('a table scrolled down and across keeps its place and its rows when another card is pinned', async ({
  page,
  database,
  app: _,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  const name = await fill(database, 200);
  const columns = Array.from({ length: 40 }, (_, n) => `${n} AS c${n}`);
  await write(page, 'RETURN 1 AS one');
  await send(page, 1);
  await write(page, `MATCH (n:${name}) RETURN ${columns.join(', ')}`);
  await send(page, 2);
  const box = card(page, 2).locator('.grid');
  await box.evaluate((element) => element.scrollTo(600, 3_000));
  const at = () => box.evaluate((element) => [element.scrollLeft, element.scrollTop]);
  await expect(card(page, 2).locator('td[data-row="0"]')).toHaveCount(0);
  const before = await at();
  expect(before).toEqual([600, 3_000]);
  // The older one goes before it, which moves the card of the table.
  await pin(page, 1).click();
  await expect(unpin(page, 1)).toBeFocused();
  expect(await order(page)).toEqual([1, 2]);
  await expect.poll(at).toEqual(before);
  // The rows drawn are those of that place.
  await box.scrollIntoViewIfNeeded();
  const [first, last] = await box.evaluate((element) => {
    const { top, bottom, left } = element.getBoundingClientRect();
    const rowAt = (y: number) =>
      document
        .elementFromPoint(left + 60, y)
        ?.closest('tr')
        ?.querySelector('[data-row]');
    return [rowAt(top + 60), rowAt(bottom - 30)].map((cell) => cell?.getAttribute('data-row'));
  });
  expect(Number(first)).toBeGreaterThan(50);
  expect(Number(last)).toBeGreaterThan(Number(first));
  await unpin(page, 1).click();
  expect(await order(page)).toEqual([2, 1]);
  await expect.poll(at).toEqual(before);
});

test('a page with no result offers no pin', async ({ page, app: _ }) => {
  await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
  await expect(page.getByRole('button', { name: /^(Pin|Unpin)/ })).toHaveCount(0);
});

test('a result is pinned and released by its button, which keeps the focus', async ({
  page,
  app: _,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await write(page, 'RETURN 1');
  for (const result of [1, 2, 3]) await send(page, result);
  const plain = await card(page, 1).evaluate((each) => getComputedStyle(each).borderTopColor);
  await pin(page, 1).focus();
  await page.keyboard.press('Enter');
  await expect(unpin(page, 1)).toBeFocused();
  await expect(unpin(page, 1)).toBeInViewport();
  expect(await order(page)).toEqual([1, 3, 2]);
  const accent = await token(page, '--accent');
  await expect(card(page, 1)).toHaveCSS('border-top-color', accent);
  expect(plain).not.toBe(accent);
  await page.keyboard.press('Space');
  await expect(pin(page, 1)).toBeFocused();
  expect(await order(page)).toEqual([3, 2, 1]);
  await expect(card(page, 1)).toHaveCSS('border-top-color', plain);
  // Two clicks of a pair on the newest, which does not move with nothing pinned: the second does
  // not release it.
  await pin(page, 3).dblclick();
  await expect(unpin(page, 3)).toHaveCount(1);
  await expect(page.getByRole('button', { name: /^Unpin/ })).toHaveCount(1);
  await expect(cards(page)).toHaveCount(3);
});

test('a held Enter pins once', async ({ page, app: _ }) => {
  await write(page, 'RETURN 1');
  for (const result of [1, 2]) await send(page, result);
  await pin(page, 1).focus();
  // Each further press down without one up is a repeat, as of a held key.
  for (let times = 0; times < 4; times++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(unpin(page, 1)).toBeFocused();
  expect(await order(page)).toEqual([1, 2]);
});

test('a sixth pin is refused in its card, and no button moves', async ({ page, app: _ }) => {
  await write(page, 'RETURN 1');
  for (const result of [1, 2, 3, 4, 5, 6]) await send(page, result);
  for (const result of [1, 2, 3, 4, 5]) await pin(page, result).click();
  /** Where the buttons of the card are, from its own corner. */
  const places = async () => {
    const corner = await card(page, 6).boundingBox();
    const buttons = [pin(page, 6), button(page, 'Close result 6')];
    return Promise.all(
      buttons.map(async (each) => {
        const box = await each.boundingBox();
        return [(box?.x ?? 0) - (corner?.x ?? 0), (box?.y ?? 0) - (corner?.y ?? 0)];
      }),
    );
  };
  // Pressed at the very bottom of the feed: what it says is drawn under it, out of sight but for
  // being scrolled to.
  await pin(page, 6).evaluate((each) => each.scrollIntoView({ block: 'end' }));
  await pin(page, 6).focus();
  const at = await places();
  await page.keyboard.press('Enter');
  const said = card(page, 6).getByRole('status').filter({ hasText: 'Not pinned' });
  await expect(said).toHaveText(
    'Not pinned: 5 results are pinned, the most this page allows. Unpin one first.',
  );
  await expect(said).toBeInViewport({ ratio: 1 });
  expect(await places()).toEqual(at);
  await unpin(page, 1).click();
  await expect(said).toHaveCount(0);
  await pin(page, 6).click();
  await expect(unpin(page, 6)).toBeFocused();
});

test('a refused pin that is pressed again takes neither the focus nor the feed later', async ({
  page,
  app: { between },
}) => {
  await page.setViewportSize({ width: 1440, height: 400 });
  await write(page, 'RETURN 1');
  await send(page, 1);
  between.set('hold');
  for (const count of [2, 3, 4]) {
    await run(page).click();
    await expect(cards(page)).toHaveCount(count);
  }
  await expect.poll(between.held).toBe(3);
  // With three running there is no room for a pin.
  await pin(page, 1).click();
  await pin(page, 1).click();
  const said = card(page, 1).getByRole('status').filter({ hasText: 'Not pinned' });
  await expect(said).toBeInViewport();
  const feed = page.locator('.feed');
  await feed.evaluate((box) => box.scrollTo(0, 0));
  await expect(pin(page, 1)).not.toBeInViewport();
  await editor(page).focus();
  between.release();
  await expect(said).toHaveCount(0);
  await expect(editor(page)).toBeFocused();
  expect(await feed.evaluate((box) => box.scrollTop)).toBe(0);
});

test('with a pin, what was removed stays in sight and the new card is not under it', async ({
  page,
  app: _,
}) => {
  await write(page, 'RETURN 0');
  await send(page, 1);
  await pin(page, 1).click();
  for (let result = 2; result <= 11; result++) await send(page, result);
  const removed = page.locator('.removed');
  await expect(removed).toHaveText('');
  let result = 11;
  for (const width of [1440, 800]) {
    await page.setViewportSize({ width, height: 700 });
    await send(page, ++result);
    await expect(removed).toHaveText(
      'The oldest result that is not pinned was removed. This page keeps 10, and the pinned ones.',
    );
    // The line that is seen: what is round it may go past the edge of a narrow feed.
    await expect(removed.locator('span')).toBeInViewport({ ratio: 1 });
    for (const colorScheme of ['light', 'dark'] as const) {
      await page.emulateMedia({ colorScheme });
      await readable(page, [['.removed span', '--text']]);
    }
    await expect(card(page, result)).toBeInViewport();
    const notice = await removed.boundingBox();
    const newest = await card(page, result).boundingBox();
    expect(newest?.y ?? 0).toBeGreaterThanOrEqual((notice?.y ?? 0) + (notice?.height ?? 0));
  }
  await expect(card(page, 1)).toHaveCount(1);
});
