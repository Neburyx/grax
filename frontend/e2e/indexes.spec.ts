/** The list of indexes and Drop, which changes the database: asked first, and sent once. */
import { expect, type Page } from '@playwright/test';
import {
  dialog,
  dropButton,
  fresh,
  hold,
  jobs,
  listed,
  make,
  methods,
  openIndexes,
  readOnly,
  row,
  SEEN,
  sideways,
  test,
} from './index-page.ts';

const notices = (page: Page) => page.locator('section.indexes').getByRole('status');
const heading = (page: Page) => page.getByRole('heading', { name: /^All indexes/ });
const confirm = (page: Page) => dialog(page).getByRole('button', { name: 'Drop index' });
const cancel = (page: Page) => dialog(page).getByRole('button', { name: 'Cancel' });

/** An online index of a label of its own, with the Indexes page showing it. */
async function one(page: Page, database: string) {
  const label = fresh();
  await make(database, label);
  await openIndexes(page);
  await expect(row(page, label)).toContainText('Online', SEEN);
  return label;
}

async function dropIt(page: Page, label: string) {
  await dropButton(page, label).click();
  await confirm(page).click();
}

test('asks before a drop, by name and from Cancel, and sends nothing unless told', async ({
  page,
  database,
  network,
}) => {
  const label = await one(page, database);
  const asked = async () => {
    await expect(dialog(page)).toHaveAccessibleName(new RegExp(`${label}.*name`));
    await expect(cancel(page)).toBeFocused();
  };

  await dropButton(page, label).click();
  await asked();
  await page.keyboard.press('Escape');
  await expect(dialog(page)).toBeHidden();
  await expect(dropButton(page, label)).toBeFocused();

  // A held key opens the question, and does not answer it.
  await hold(page, 'Enter');
  await expect(dropButton(page, label)).toBeFocused();
  await dropButton(page, label).dblclick();
  await asked();
  await cancel(page).click();
  await expect(dialog(page)).toBeHidden();
  await expect(row(page, label)).toContainText('Online');
  expect(methods(network)).toEqual([]);
});

test('drops once on a held Enter, and follows the job to its end', async ({
  page,
  database,
  network,
}) => {
  const label = await one(page, database);
  await dropButton(page, label).click();
  await page.keyboard.press('Tab');
  await expect(confirm(page)).toBeFocused();
  await hold(page, 'Enter');
  await expect(heading(page)).toBeFocused();
  await expect(jobs(page)).toContainText('Dropped', SEEN);
  await expect(row(page, label)).toHaveCount(0, SEEN);
  expect(methods(network)).toEqual(['DELETE']);
  expect(await listed(database, label)).toBeUndefined();
});

test('a drop that never reached the server: unknown, and the index is in the list', async ({
  page,
  database,
  network,
}) => {
  const label = await one(page, database);
  network.plan('drop');
  await dropIt(page, label);
  await expect(notices(page)).toContainText('Outcome unknown', SEEN);
  await expect(notices(page)).toContainText('is in the list, online.', SEEN);
  await expect(dropButton(page, label)).toHaveAttribute('aria-disabled', 'false');
  expect(methods(network)).toEqual(['DELETE']);
});

test('a drop whose answer was lost: unknown, and the index is not in the list', async ({
  page,
  database,
  network,
}) => {
  const label = await one(page, database);
  network.plan('hold');
  await dropIt(page, label);
  const held = await network.held(0);
  await held.answered;
  expect(held.statement.answer?.status).toBe(202);
  await expect.poll(() => listed(database, label), SEEN).toBeUndefined();
  held.reset();
  await expect(notices(page)).toContainText('Outcome unknown', SEEN);
  await expect(notices(page)).toContainText('is not in the list.', SEEN);
  await expect(row(page, label)).toHaveCount(0);
  expect(methods(network)).toEqual(['DELETE']);
});

test('an index dropped and made anew while the question is open sends no DELETE', async ({
  page,
  database,
  network,
}) => {
  const label = await one(page, database);
  await dropButton(page, label).click();
  await expect(cancel(page)).toBeFocused();
  const gone = await fetch(`${database}/indexes`, {
    method: 'DELETE',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ format_version: 3, label, property: 'name' }),
  });
  expect(gone.status).toBe(202);
  await expect.poll(() => listed(database, label), SEEN).toBeUndefined();
  await make(database, label);
  // The page's own read of the list finds it, and closes the question.
  await expect(dialog(page)).toBeHidden(SEEN);
  await expect(notices(page)).toContainText('Nothing was sent');
  await expect(heading(page)).toBeFocused();
  await expect(row(page, label)).toContainText('Online', SEEN);
  expect(methods(network)).toEqual([]);
});

test('with Read-only on, Drop says why it is off and asks nothing', async ({
  page,
  database,
  network,
}) => {
  await readOnly(page).click();
  const label = await one(page, database);
  await expect(dropButton(page, label)).toHaveAttribute('aria-disabled', 'true');
  await expect(dropButton(page, label)).toHaveAccessibleDescription(/Read-only is on/);
  // Where a question opened, its Cancel would have the focus, and the next key would close it.
  await dropButton(page, label).click({ force: true });
  await expect(dropButton(page, label)).toBeFocused();
  await dropButton(page, label).press('Enter');
  await expect(dropButton(page, label)).toBeFocused();
  await expect(dialog(page)).toBeHidden();
  expect(methods(network)).toEqual([]);
});

test('draws hostile names as text only, at 320 wide too, and offers no drop it cannot send', async ({
  page,
  network,
}) => {
  const markup = '<img src=x onerror=alert(1)>';
  const names = [markup, 'a\u202eb\u0000c\r\nd', 'W'.repeat(10_000)];
  await page.route('**/indexes', (route) =>
    route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify({
        format_version: 3,
        indexes: names.map((label, at) => ({
          label,
          property: 'name',
          index_id: at,
          generation: 0,
          state: 'online',
        })),
      }),
    }),
  );
  await page.setViewportSize({ width: 320, height: 480 });
  await openIndexes(page);
  const table = page.getByRole('table');
  // At this width the head of the table is not drawn: the rows of its body are counted.
  await expect(table.locator('tbody tr')).toHaveCount(3);
  await expect(table).toContainText(markup);
  await expect(table).toContainText('\\u202E');
  await expect(table).not.toContainText('\u202e');
  await expect(table.locator('img')).toHaveCount(0);
  await expect(table.getByText('Online', { exact: true })).toHaveCount(3);
  expect(await sideways(page)).toBe(false);

  // Only the name of letters can be sent; the others say why they have no Drop.
  const drops = table.getByRole('button', { name: /^Drop index on/ });
  await expect(drops).toHaveCount(1);
  await expect(table.getByText('This page cannot drop it')).toHaveCount(2);
  // The longest: the question scrolls, and both of its buttons can still be reached.
  await drops.click();
  await expect(cancel(page)).toBeFocused();
  await confirm(page).scrollIntoViewIfNeeded();
  await expect(confirm(page)).toBeInViewport({ ratio: 1 });
  await expect(cancel(page)).toBeInViewport();
  expect(await sideways(page)).toBe(false);
  await page.keyboard.press('Escape');
  await expect(dialog(page)).toBeHidden();
  expect(methods(network)).toEqual([]);
});

test('tells apart two long labels that differ in their last letter', async ({ page, network }) => {
  const labels = ['X', 'Y'].map((last) => 'A'.repeat(1999) + last);
  await page.route('**/indexes', (route) =>
    route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify({
        format_version: 3,
        indexes: labels.map((label, at) => ({
          label,
          property: 'name',
          index_id: at,
          generation: 0,
          state: 'online',
        })),
      }),
    }),
  );
  await openIndexes(page);
  const drops = page.getByRole('table').getByRole('button', { name: /^Drop index on/ });
  await expect(drops).toHaveCount(2);
  const [one, other] = [
    await drops.nth(0).getAttribute('aria-label'),
    await drops.nth(1).getAttribute('aria-label'),
  ];
  expect(one).not.toBe(other);
  // The question holds the whole name of the one that was pressed.
  const box = dialog(page).getByRole('group', { name: 'The whole label and property' });
  for (const [at, label] of labels.entries()) {
    await drops.nth(at).click();
    await expect(box.getByRole('paragraph').first()).toHaveText(`Label ${label}`);
    await page.keyboard.press('Escape');
    await expect(dialog(page)).toBeHidden();
  }
  expect(methods(network)).toEqual([]);
});
