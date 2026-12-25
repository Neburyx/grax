/** The saved statements. */
import { expect, type Page } from '@playwright/test';
import { copied, editor, lines, paste, readable, test } from './editor-page.ts';

const NONE = 'Nothing saved yet. Write a statement and choose Save.';
const HINT = 'Choose a statement to put it in the editor. It is not run.';
const kept = (count: number) =>
  `${count} of 200. Kept on this device, for this address and port, without parameter values.`;
const DAMAGED = 'What is stored here cannot be read as saved statements. It is left as it is.';
const BLOCKED =
  'This browser does not let the page store anything: nothing can be saved or listed.';

const opener = (page: Page) => page.getByRole('button', { name: 'Saved', exact: true });
const drawer = (page: Page) => page.getByRole('complementary', { name: 'Saved' });
/** The panel's own sentences, and not those of what else it holds. */
const said = (page: Page) => page.locator('.saved > p, .saved > [role="status"] p');
const list = (page: Page) => page.getByRole('list', { name: 'Saved statements' });
const entries = (page: Page) => list(page).locator('.saved-use');
const saving = (page: Page) => page.getByRole('button', { name: 'Save statement' });
const dialog = (page: Page) => page.getByRole('dialog', { name: 'Save statement' });
const field = (page: Page) => dialog(page).getByRole('textbox', { name: 'Name' });
const stored = (page: Page) => page.evaluate(() => localStorage.getItem('saved'));
const listOf = (...queries: [name: string, statement: string][]) =>
  JSON.stringify({ v: 1, queries: queries.map(([name, statement]) => ({ name, statement })) });

/** As another tab, or an earlier visit, would have left it. Before the drawer is opened. */
const leave = (page: Page, text: string) =>
  page.evaluate((value) => localStorage.setItem('saved', value), text);

async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await page.keyboard.press('Backspace');
  await paste(page, statement);
}

async function save(page: Page, statement: string, name: string) {
  await write(page, statement);
  await saving(page).click();
  await field(page).fill(name);
  await dialog(page).getByRole('button', { name: 'Save', exact: true }).click();
  await expect(dialog(page)).toBeHidden();
}

async function reload(page: Page) {
  await page.reload();
  await expect(page.locator('html[data-ready]')).toHaveCount(1);
}

test('the rail opens the drawer of Saved, by its name', async ({ page, app: _ }) => {
  await opener(page).click();
  await expect(drawer(page)).toBeFocused();
  await expect(opener(page)).toHaveAttribute('aria-expanded', 'true');
  await expect(said(page)).toHaveText([NONE, kept(0)]);
  await expect(drawer(page).getByRole('listitem')).toHaveCount(0);
});

test('saves under a name, by keyboard, and a held key saves nothing', async ({ page, app: _ }) => {
  await saving(page).click();
  await expect(page.getByRole('dialog')).toHaveCount(0);
  await expect(page.getByText('Write a statement first.')).toBeVisible();

  await write(page, 'RETURN 1');
  await saving(page).focus();
  // The key that opened it is still down, and repeats into the field.
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await expect(dialog(page)).toBeVisible();
  expect(await stored(page)).toBeNull();
  await page.keyboard.up('Enter');
  await expect(field(page)).toBeFocused();
  await expect(field(page)).toHaveValue('Untitled');
  // It was selected, so this takes its place.
  await page.keyboard.type('one');
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(dialog(page)).toBeHidden();
  await expect(saving(page)).toBeFocused();
  await expect(page.getByText('Saved.', { exact: true })).toBeVisible();
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [['.save-said', '--text-2']]);
  }
  expect(await stored(page)).toBe(listOf(['one', 'RETURN 1']));

  // `Esc` leaves it unsaved.
  await write(page, 'RETURN 2');
  await saving(page).click();
  await page.keyboard.press('Escape');
  await expect(dialog(page)).toBeHidden();
  expect(await stored(page)).toBe(listOf(['one', 'RETURN 1']));
});

test('takes back what was said of a save once the list or the text changes', async ({
  page,
  app: _,
}) => {
  const said = page.locator('.save-said');
  await saving(page).click();
  await expect(said).toHaveText('Write a statement first.');
  await write(page, 'RETURN 1');
  await expect(said).toHaveText('');
  await save(page, 'RETURN 1', 'one');
  await expect(said).toHaveText('Saved.');
  await write(page, 'RETURN 2');
  await expect(said).toHaveText('');
  // The list, by a deletion in the drawer, with the text as it was.
  await save(page, 'RETURN 2', 'two');
  await expect(said).toHaveText('Saved.');
  await opener(page).click();
  await expect(said).toHaveText('Saved.');
  await page.getByRole('button', { name: 'Delete one' }).click();
  await expect(said).toHaveText('');
});

test('keeps saved statements over a reload, the newest first', async ({ page, app: _ }) => {
  await save(page, 'RETURN 1', 'one');
  await save(page, 'RETURN 2', '');
  await reload(page);
  await opener(page).click();
  await expect(said(page)).toHaveText([HINT, kept(2)]);
  await expect(entries(page)).toHaveText(['Untitled RETURN 2', 'one RETURN 1']);
  expect(await stored(page)).toBe(listOf(['one', 'RETURN 1'], ['Untitled', 'RETURN 2']));
  expect(await page.context().cookies()).toEqual([]);
});

test('follows what another tab saves', async ({ page, app }) => {
  await opener(page).click();
  const other = await page.context().newPage();
  await other.goto(app.origin);
  await expect(other.locator('html[data-ready]')).toHaveCount(1);
  await save(other, 'RETURN 1', 'from the other');
  await expect(entries(page)).toHaveText(['from the other RETURN 1']);
  await other.close();
});

test('puts a chosen statement in the editor, and runs nothing', async ({ page, app }) => {
  const statement = `RETURN${'\n'.repeat(100)}'${'x'.repeat(300)}' AS v`;
  await leave(page, listOf(['long', statement]));
  await write(page, 'draft');
  await opener(page).click();
  const asked = app.log.length;
  await expect(entries(page).locator('.more')).toHaveText(
    `… ${statement.length - 200} more characters`,
  );
  const box = await entries(page)
    .locator('.saved-statement')
    .evaluate((element) => ({
      height: element.clientHeight,
      line: Number.parseFloat(getComputedStyle(element).lineHeight),
    }));
  expect(box.height).toBeLessThanOrEqual(3 * box.line + 1);

  await entries(page).dblclick();
  await expect(editor(page)).toBeFocused();
  expect(await copied(page)).toBe(statement);
  // One step, whatever the second click did.
  await page.keyboard.press('ControlOrMeta+z');
  await expect.poll(() => lines(page)).toBe('draft');
  expect(app.log).toHaveLength(asked);
});

test('deletes one at a time, and keeps the focus in the drawer', async ({ page, app: _ }) => {
  await leave(page, listOf(['a', 'RETURN 1'], ['b', 'RETURN 2'], ['c', 'RETURN 3']));
  await opener(page).click();
  const remove = (name: string) => page.getByRole('button', { name: `Delete ${name}` });
  // Drawn c, b, a: the one below takes the place of the one deleted.
  await remove('b').focus();
  await page.keyboard.press('Enter');
  await expect(remove('a')).toBeFocused();
  await expect(entries(page)).toHaveText(['c RETURN 3', 'a RETURN 1']);
  // The last one: the one above.
  await page.keyboard.press('Space');
  await expect(remove('c')).toBeFocused();
  // Held, it repeats on the next button and deletes no more.
  await leave(page, listOf(['d', 'RETURN 4'], ['e', 'RETURN 5'], ['f', 'RETURN 6']));
  await reload(page);
  await opener(page).click();
  await remove('f').focus();
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(entries(page)).toHaveText(['e RETURN 5', 'd RETURN 4']);
  await remove('e').dblclick();
  await expect(entries(page)).toHaveText(['d RETURN 4']);
  await remove('d').click();
  await expect(drawer(page)).toBeFocused();
  await expect(said(page)).toHaveText([NONE, kept(0)]);
});

test('keeps the focus by when another tab deletes the focused entry', async ({ page, app }) => {
  const one: [string, string] = ['one', 'RETURN 1'];
  const two: [string, string] = ['two', 'RETURN 2'];
  const three: [string, string] = ['three', 'RETURN 3'];
  const other = await page.context().newPage();
  await other.goto(app.origin);
  await expect(other.locator('html[data-ready]')).toHaveCount(1);
  await leave(page, listOf(one, two, three));
  await opener(page).click();
  const remove = (name: string) => page.getByRole('button', { name: `Delete ${name}` });
  // Drawn three, two, one. The middle one goes: the one below takes its place.
  await entries(page).nth(1).focus();
  await leave(other, listOf(one, three));
  await expect(entries(page)).toHaveCount(2);
  await expect(entries(page).nth(1)).toBeFocused();
  // The last one: the one above.
  await leave(other, listOf(three));
  await expect(entries(page)).toHaveCount(1);
  await expect(entries(page)).toBeFocused();
  // The only one: the drawer.
  await leave(other, listOf());
  await expect(drawer(page)).toBeFocused();
  // The same from a Delete button, which keeps to its kind.
  await leave(other, listOf(one, two, three));
  await remove('two').focus();
  await leave(other, listOf(one, three));
  await expect(remove('one')).toBeFocused();
  await leave(other, listOf(three));
  await expect(remove('three')).toBeFocused();
  await leave(other, listOf());
  await expect(drawer(page)).toBeFocused();
  await other.close();
});

test('says that the store is blocked, and saves nothing', async ({ page, app: _ }) => {
  await page.addInitScript(() => {
    Object.defineProperty(window, 'localStorage', {
      get() {
        throw new DOMException('blocked', 'SecurityError');
      },
    });
  });
  await reload(page);
  await opener(page).click();
  await expect(said(page)).toHaveText([BLOCKED]);
  await write(page, 'RETURN 1');
  await saving(page).click();
  await dialog(page).getByRole('button', { name: 'Save', exact: true }).click();
  await expect(dialog(page).getByRole('status')).toHaveText(
    'Not saved: this browser does not let the page store anything.',
  );
});

test('says that the store is full, and keeps what it holds', async ({ page, app: _ }) => {
  await page.addInitScript(() => {
    const set = Storage.prototype.setItem;
    Storage.prototype.setItem = function (key, value) {
      // Full from the moment the page's `data-full` says so.
      if (key === 'saved' && document.documentElement.dataset.full) {
        throw new DOMException('full', 'QuotaExceededError');
      }
      set.call(this, key, value);
    };
  });
  await reload(page);
  await save(page, 'RETURN 1', 'one');
  await page.evaluate(() => {
    document.documentElement.dataset.full = 'true';
  });
  await write(page, 'RETURN 2');
  await saving(page).click();
  await dialog(page).getByRole('button', { name: 'Save', exact: true }).click();
  await expect(dialog(page).getByRole('status')).toHaveText(
    'Not saved: the browser did not take it. Its storage may be full.',
  );
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [['.saved-refused', '--text-2']]);
  }
  await dialog(page).getByRole('button', { name: 'Cancel' }).click();
  await opener(page).click();
  await expect(entries(page)).toHaveText(['one RETURN 1']);
  const remove = page.getByRole('button', { name: 'Delete one' });
  await remove.focus();
  await page.keyboard.press('Enter');
  await expect(said(page)).toHaveText([
    'Not deleted: the browser did not take the change.',
    HINT,
    kept(1),
  ]);
  await expect(entries(page)).toHaveText(['one RETURN 1']);
  await expect(remove).toBeFocused();
  expect(await stored(page)).toBe(listOf(['one', 'RETURN 1']));
});

test('says that what is stored is damaged, and leaves it', async ({ page, app: _ }) => {
  await leave(page, 'not ours');
  await opener(page).click();
  await expect(said(page)).toHaveText([DAMAGED]);
  await write(page, 'RETURN 1');
  await saving(page).click();
  await dialog(page).getByRole('button', { name: 'Save', exact: true }).click();
  await expect(dialog(page).getByRole('status')).toContainText('cannot be read');
  expect(await stored(page)).toBe('not ours');
});

test('draws hostile names and statements as text', async ({ page, app: _ }) => {
  const name = '<img src=x onerror=alert(1)>\u202e"';
  const statement = "RETURN '<script>alert(2)</script>\u202e'";
  await save(page, statement, name);
  // Kept as typed: what is escaped is only what is drawn.
  expect(await stored(page)).toBe(listOf([name, statement]));
  await leave(page, listOf([name, statement], ['n'.repeat(5000), 'RETURN 2']));
  await opener(page).click();
  await expect(entries(page).last()).toContainText('<img src=x onerror=alert(1)>\\u202E"');
  await expect(entries(page).last()).toContainText("'<script>alert(2)</script>\\u202E'");
  await expect(entries(page).first()).toContainText('… 4,900 more characters');
  await expect(drawer(page).locator('img, script')).toHaveCount(0);
  await expect(list(page).getByRole('button', { name: /^Delete <img src=x/ })).toHaveCount(1);
  expect(await drawer(page).evaluate((element) => element.scrollWidth - element.clientWidth)).toBe(
    0,
  );
});

for (const scheme of ['light', 'dark'] as const) {
  test(`can be read in the ${scheme} theme`, async ({ page, app: _ }) => {
    await page.emulateMedia({ colorScheme: scheme });
    await leave(page, listOf(['one', `RETURN '${'x'.repeat(300)}' AS v`]));
    await opener(page).click();
    await readable(page, [
      ['.saved-title', '--text'],
      ['.saved-statement', '--text'],
      ['.saved .more', '--text-2'],
      ['.saved > p', '--text-2'],
    ]);
    await write(page, 'RETURN 1');
    await saving(page).click();
    await readable(page, [
      ['dialog[open] > div > p', '--text'],
      ['.saved-name', '--text'],
    ]);
    await page.keyboard.press('Escape');
    // The heading of the dialog opened from the drawer is not spaced as the drawer's own is.
    await drawer(page).getByRole('button', { name: 'Clear local data' }).click();
    await expect(page.getByRole('heading', { name: 'Clear local data?' })).toHaveCSS(
      'margin-bottom',
      '6px',
    );
  });
}
