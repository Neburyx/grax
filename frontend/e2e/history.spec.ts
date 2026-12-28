/** The history of the statements run. */
import { expect, type Page } from '@playwright/test';
import { test } from './app-page.ts';
import { copied, editor, lines, paste, readable } from './editor-page.ts';

const NONE = 'Nothing listed. Statements you run from now on are listed here.';
const KEPT = 'Kept until this page is reloaded or closed. Parameter values are not kept.';
const DROPPED =
  'The oldest statements have been removed: history holds at most 200 statements and 1 MiB of text.';
const UNLISTED = 'A statement larger than 1 MiB was not listed.';

const opener = (page: Page) => page.getByRole('button', { name: 'History', exact: true });
const drawer = (page: Page) => page.getByRole('complementary', { name: 'History' });
const list = (page: Page) => page.getByRole('list', { name: 'Statements run on this page' });
const listed = (page: Page) => list(page).getByRole('button');
const card = (page: Page) => page.getByRole('article').first();

async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
}
const press = (page: Page) => page.getByRole('button', { name: 'Run', exact: true }).click();
/** Runs a statement and waits for its end, so that the next is the only one going. */
async function run(page: Page, statement: string, mark = 'Complete') {
  await write(page, statement);
  await press(page);
  await expect(card(page).getByRole('heading')).toHaveText(mark);
}

test('the rail opens the drawer of History, by its name', async ({ page, app: _ }) => {
  await opener(page).click();
  await expect(drawer(page)).toBeFocused();
  await expect(opener(page)).toHaveAttribute('aria-expanded', 'true');
  await expect(drawer(page).locator('p')).toHaveText([NONE, KEPT]);
  await expect(drawer(page).getByRole('listitem')).toHaveCount(0);
});

test('lists what was run while it was shut, the newest first', async ({ page, app: _ }) => {
  await page.clock.setFixedTime(new Date(2026, 0, 2, 0, 5));
  await run(page, 'RETURN 1');
  await page.clock.setFixedTime(new Date(2026, 0, 2, 14, 32));
  await run(page, 'RETURN', 'Failed');
  await opener(page).click();
  await expect(drawer(page).locator('p')).toHaveText([KEPT]);
  await expect(listed(page)).toHaveText(['Failed 14:32 RETURN', 'Complete 00:05 RETURN 1']);
  // Close, then the entries from the newest.
  await page.keyboard.press('Tab');
  await expect(page.getByRole('button', { name: 'Close History' })).toBeFocused();
  await page.keyboard.press('Tab');
  await expect(listed(page).first()).toBeFocused();
});

test('is not drawn again for what the page draws besides', async ({ page, app: _ }) => {
  await run(page, 'RETURN 1');
  // Each drawing of the list asks its clock for the time of each entry.
  await page.evaluate(() => {
    const { prototype } = Intl.DateTimeFormat;
    const real = Object.getOwnPropertyDescriptor(prototype, 'format')?.get;
    Object.assign(window, { drawn: 0 });
    Object.defineProperty(prototype, 'format', {
      configurable: true,
      get() {
        (window as unknown as { drawn: number }).drawn++;
        return real?.call(this);
      },
    });
  });
  const drawn = () => page.evaluate(() => (window as unknown as { drawn: number }).drawn);
  await opener(page).click();
  await expect(listed(page)).toHaveCount(1);
  const opened = await drawn();
  expect(opened).toBeGreaterThan(0);
  // Read-only is the page's own, as a frame of a run is: it draws the page again.
  const readOnly = page.getByRole('switch', { name: 'Read-only' });
  await readOnly.click();
  await expect(readOnly).toHaveAttribute('aria-checked', 'true');
  await readOnly.click();
  await expect(readOnly).toHaveAttribute('aria-checked', 'false');
  expect(await drawn()).toBe(opened);
  // What it lists does draw it.
  await run(page, 'RETURN 2');
  expect(await drawn()).toBeGreaterThan(opened);
});

test('follows a run while it is open', async ({ page, app }) => {
  app.between.set('hold');
  await write(page, 'RETURN 1');
  await press(page);
  await opener(page).click();
  await expect(listed(page)).toHaveText([/^Running /]);
  await expect.poll(app.between.held).toBe(1);
  app.between.release();
  await expect(listed(page)).toHaveText([/^Complete /]);
});

test('keeps an unknown end after its result is closed', async ({ page, app }) => {
  app.between.set('break');
  await write(page, 'CREATE (:FromHistory)');
  await press(page);
  await expect(card(page).getByRole('heading')).toHaveText('Outcome unknown');
  await page.getByRole('button', { name: 'Close result 1' }).click();
  await expect(page.getByRole('article')).toHaveCount(0);
  await opener(page).click();
  await expect(listed(page)).toHaveText([/^Outcome unknown .*CREATE \(:FromHistory\)$/]);
});

test('puts a chosen statement in the editor, and runs nothing', async ({ page, app }) => {
  await run(page, 'RETURN 1');
  await run(page, 'RETURN 2');
  await write(page, 'draft');
  await opener(page).click();
  const first = listed(page).last();
  const undone = async () => {
    await page.keyboard.press('ControlOrMeta+z');
    await expect.poll(() => lines(page)).toBe('draft');
  };

  await first.click();
  await expect(editor(page)).toBeFocused();
  await expect.poll(() => lines(page)).toBe('RETURN 1');
  await undone();

  await first.focus();
  // Held, the key repeats into the editor, and types nothing there.
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(editor(page)).toBeFocused();
  await expect.poll(() => lines(page)).toBe('RETURN 1');
  await undone();

  await first.focus();
  await page.keyboard.press('Space');
  await expect.poll(() => lines(page)).toBe('RETURN 1');
  await undone();

  await first.dblclick();
  await expect(editor(page)).toBeFocused();
  await expect.poll(() => lines(page)).toBe('RETURN 1');
  await undone();
  expect(app.sent).toHaveLength(2);
  await expect(page.getByRole('article')).toHaveCount(2);
});

/** The cursor at the very end of the text, where Down may come forward. */
const up = (page: Page) => page.keyboard.press('ArrowUp');
const down = (page: Page) => page.keyboard.press('ArrowDown');

test('the arrows go through what was run, give the draft back and send nothing', async ({
  page,
  app,
}) => {
  await run(page, 'RETURN 1');
  await run(page, 'RETURN 2\nAS two');
  await write(page, 'draft');
  const said = page.locator('.cm-announced');

  await up(page);
  await expect.poll(() => lines(page)).toBe('RETURN 2\nAS two');
  await expect(said).toContainText('2 of 2');
  await up(page);
  await expect.poll(() => lines(page)).toBe('RETURN 1');
  await down(page);
  await expect.poll(() => lines(page)).toBe('RETURN 2\nAS two');
  await down(page);
  await expect.poll(() => lines(page)).toBe('draft');
  // The cursor is back where it was.
  await page.keyboard.type('!');
  await expect.poll(() => lines(page)).toBe('draft!');

  await up(page);
  await expect.poll(() => lines(page)).toBe('RETURN 2\nAS two');
  await up(page);
  await expect.poll(() => lines(page)).toBe('RETURN 1');
  // One undo gives back the draft, however far the walk went, and ends it.
  await page.keyboard.press('ControlOrMeta+z');
  await expect.poll(() => lines(page)).toBe('draft!');
  await down(page);
  await expect.poll(() => lines(page)).toBe('draft!');

  // With Shift the arrow selects, as ever.
  await page.keyboard.press('Shift+ArrowUp');
  await page.keyboard.type('x');
  await expect.poll(() => lines(page)).toBe('x');

  // A statement chosen in History starts the walk anew from the newest.
  await up(page);
  await opener(page).click();
  await listed(page).last().click();
  await expect.poll(() => lines(page)).toBe('RETURN 1');
  await up(page);
  await expect.poll(() => lines(page)).toBe('RETURN 2\nAS two');

  // Tab still leaves.
  await page.keyboard.press('Tab');
  await expect(editor(page)).not.toBeFocused();
  expect(app.sent).toHaveLength(2);
});

test('the arrows are the list of completions’ while it is open', async ({ page, app: _ }) => {
  await run(page, 'RETURN 1');
  await page.route('**/schema', (route) =>
    route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify({
        format_version: 3,
        labels: ['City', 'Person'],
        relationship_types: [],
        property_keys: [],
      }),
    }),
  );
  await page.getByRole('button', { name: 'Schema', exact: true }).click();
  await page.getByRole('button', { name: 'Refresh', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Write a query for City' })).toBeVisible();
  await page.getByRole('button', { name: 'Close Schema' }).click();

  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await page.keyboard.type('MATCH (n:');
  const options = page.getByRole('listbox', { name: 'Completions' }).getByRole('option');
  await expect(options).toHaveText(['City', 'Person']);
  // The library takes no key for a moment after the list opens, and an arrow pressed in it moves
  // the cursor and shuts the list. Only a time passed ends that, as in the completion's own spec.
  await page.waitForTimeout(150);
  await down(page);
  await expect(options.nth(1)).toHaveAttribute('aria-selected', 'true');
  await up(page);
  await expect(options.first()).toHaveAttribute('aria-selected', 'true');
  expect(await lines(page)).toBe('MATCH (n:');
  await page.keyboard.press('Escape');
  await expect(options).toHaveCount(0);
  await up(page);
  await expect.poll(() => lines(page)).toBe('RETURN 1');
});

test('the arrows leave a text that is being composed alone', async ({ page, app: _ }) => {
  await run(page, 'RETURN 1');
  await write(page, 'draft ');
  const input = await page.context().newCDPSession(page);
  await input.send('Input.imeSetComposition', { text: 'ka', selectionStart: 2, selectionEnd: 2 });
  await up(page);
  await expect.poll(() => lines(page)).toBe('draft ka');
  await input.send('Input.insertText', { text: 'か' });
  await expect.poll(() => lines(page)).toBe('draft か');
});

test('draws a hostile statement as text', async ({ page, app: _ }) => {
  await run(page, "RETURN '<img src=x onerror=alert(1)>\u202e'");
  await opener(page).click();
  await expect(listed(page)).toContainText("'<img src=x onerror=alert(1)>\\u202E'");
  await expect(drawer(page).locator('img')).toHaveCount(0);
  await expect(drawer(page).locator('bdi .escaped')).toHaveText('\\u202E');
});

test('bounds what it draws of a long statement, and gives all of it', async ({ page, app: _ }) => {
  const statement = `RETURN${'\n'.repeat(100)}'${'x'.repeat(300)}' AS v`;
  await run(page, statement);
  await write(page, '');
  await opener(page).click();
  const text = listed(page).locator('.history-statement');
  const more = listed(page).locator('.more');
  await expect(more).toHaveText(`… ${statement.length - 200} more characters`);
  // One line, cut, and what is said of the rest is under it, not cut off.
  const box = await text.evaluate((element) => ({
    height: element.clientHeight,
    hidden: element.scrollWidth - element.clientWidth,
    line: Number.parseFloat(getComputedStyle(element).lineHeight),
    bottom: element.getBoundingClientRect().bottom,
  }));
  expect(box.height).toBeLessThanOrEqual(box.line + 1);
  expect(box.hidden).toBeGreaterThan(0);
  // The line breaks take no line of their own: the string is in sight, not a hundred lines down.
  const string = await text.locator('bdi').evaluate((element) => element.getClientRects()[0]?.top);
  expect(string).toBeLessThan(box.bottom - 1);
  await expect(more).toBeInViewport({ ratio: 1 });
  expect((await more.boundingBox())?.y).toBeGreaterThanOrEqual(box.bottom - 1);
  await listed(page).click();
  expect(await copied(page)).toBe(statement);
});

test('says when a statement is let go, or is not listed', async ({ page, app: _ }) => {
  /** Whatever the server makes of one this large, it is listed or not by its size. */
  const send = async (statement: string, result: number) => {
    await write(page, statement);
    await press(page);
    await expect(card(page)).toHaveAccessibleName(new RegExp(`^Result ${result}, (?!Running)`));
  };
  const sized = (character: string, length: number) => `RETURN '${character.repeat(length)}' AS v`;
  await opener(page).click();
  await send(sized('a', 600_000), 1);
  await send(sized('b', 600_000), 2);
  await expect(drawer(page).getByRole('status')).toHaveText(DROPPED);
  await expect(listed(page)).toHaveText([/ RETURN 'b/]);
  await send(sized('c', 1_048_576), 3);
  await expect(drawer(page).getByRole('status').locator('p')).toHaveText([DROPPED, UNLISTED]);
  await expect(listed(page)).toHaveText([/ RETURN 'b/]);
});

test('is empty after a reload, with nothing of it stored', async ({ page, app: _ }) => {
  await run(page, "RETURN 'planted-in-history'");
  await opener(page).click();
  await expect(listed(page)).toHaveCount(1);
  const stored = await page.evaluate(() =>
    JSON.stringify([{ ...localStorage }, { ...sessionStorage }]),
  );
  expect(stored).not.toContain('planted-in-history');
  await page.reload();
  await expect(page.locator('html[data-ready]')).toHaveCount(1);
  await opener(page).click();
  await expect(drawer(page).locator('p')).toHaveText([NONE, KEPT]);
});

for (const scheme of ['light', 'dark'] as const) {
  test(`can be read in the ${scheme} theme`, async ({ page, app: _ }) => {
    await page.emulateMedia({ colorScheme: scheme });
    // Over 1 MiB, for the notice.
    await write(page, `RETURN '${'a'.repeat(1_048_576)}' AS v`);
    await press(page);
    await expect(card(page)).toHaveAccessibleName(/^Result 1, (?!Running)/);
    // Listed, and cut, for what says so.
    await run(page, `RETURN '${'x'.repeat(300)}' AS v`);
    await opener(page).click();
    await readable(page, [
      ['.history time', '--text-2'],
      ['.history-statement', '--text'],
      ['.history .more', '--text-2'],
      ['.history > p', '--text-2'],
      ['.history [role="status"] p', '--text-2'],
    ]);
  });
}
