/** The controls that feed and keep statements, by keyboard. */
import { expect, type Page } from '@playwright/test';
import { test as served } from './app-page.ts';
import { editor, paste, readable, test } from './editor-page.ts';
import { checked, SCHEMES, walk, within } from './seen.ts';

const button = (page: Page, name: string) => page.getByRole('button', { name, exact: true });
const drawers = (page: Page) => page.getByRole('complementary');
const dialog = (page: Page) => page.getByRole('dialog');
const themed = (page: Page) => page.getByRole('button', { name: /^Use (dark|light) theme$/ });
const newest = (page: Page) => page.getByRole('article').first();
const options = (page: Page) =>
  page.getByRole('listbox', { name: 'Completions' }).getByRole('option');

/** Types over what the editor holds, as a list of names is only offered to what is typed. */
async function typed(page: Page, statement: string) {
  await editor(page).click();
  // A list left open goes first, so that what is expected is not what was there.
  await page.keyboard.press('Escape');
  await page.keyboard.press('ControlOrMeta+a');
  await page.keyboard.press('Backspace');
  await expect(options(page)).toHaveCount(0);
  await page.keyboard.type(statement);
}

async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
}

async function run(page: Page, statement: string) {
  const cards = page.getByRole('article');
  const before = await cards.count();
  await write(page, statement);
  await button(page, 'Run').click();
  await expect(cards).toHaveCount(before + 1);
  await expect(newest(page).getByRole('heading')).toHaveText('Complete');
}

/** What the chip of a label or a relationship type is called. */
const query = (name: string) => `Write a query for ${name}`;

/** Has the page read a schema of these labels, and leaves the drawer of Schema open. */
async function schema(page: Page, labels: string[]) {
  await page.route('**/schema', (route) =>
    route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify({
        format_version: 3,
        labels,
        relationship_types: ['KNOWS'],
        property_keys: ['age'],
      }),
    }),
  );
  await button(page, 'Schema').click();
  await button(page, 'Refresh').click();
  await expect(button(page, query(labels[0] ?? ''))).toBeVisible();
}

/** Saved as another tab would have left it, before the drawer is opened. */
const leave = (page: Page) =>
  page.evaluate(() => {
    const queries = [
      { name: 'one', statement: 'RETURN 1' },
      { name: 'two', statement: 'RETURN 2' },
    ];
    localStorage.setItem('saved', JSON.stringify({ v: 1, queries }));
  });

/** In both themes, Tab reaches these one after another, from the first stop or from `from`. */
async function reached(page: Page, expected: unknown[], from?: string) {
  for (const colorScheme of SCHEMES) {
    await page.emulateMedia({ colorScheme });
    const names = await walk(page, 200);
    const at = from === undefined ? 0 : names.indexOf(from);
    expect(names.slice(at, at + expected.length), colorScheme).toEqual(expected);
  }
}

/** Each text is in its token and can be read, in both themes. */
async function read(page: Page, texts: [string, string][]) {
  for (const colorScheme of SCHEMES) {
    await page.emulateMedia({ colorScheme });
    await readable(page, texts);
  }
}

test('a drawer is opened and left by keys, and the focus comes back', async ({ page, app: _ }) => {
  for (const name of ['Schema', 'History', 'Saved']) {
    const opener = button(page, name);
    const close = button(page, `Close ${name}`);
    await opener.press('Enter');
    await expect(drawers(page)).toBeFocused();
    await expect(drawers(page)).toHaveCSS('outline-style', 'solid');
    await page.keyboard.press('Escape');
    await expect(drawers(page)).toHaveCount(0);
    await expect(opener).toBeFocused();

    await page.keyboard.press('Space');
    await page.keyboard.press('Tab');
    // Schema has its Refresh in the head, before Close.
    if (name === 'Schema') {
      await expect(button(page, 'Refresh')).toBeFocused();
      await page.keyboard.press('Tab');
    }
    await expect(close).toBeFocused();
    await page.keyboard.press('Enter');
    await expect(drawers(page)).toHaveCount(0);
    await expect(opener).toBeFocused();
  }
  // Held, `Enter` opens it once.
  const opener = button(page, 'Schema');
  await opener.focus();
  await page.keyboard.down('Enter');
  await opener.focus();
  await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(drawers(page)).toHaveCount(1);
});

served('every stop of the drawers is named and shows the focus', async ({ page, app: _ }) => {
  served.setTimeout(240_000);
  await run(page, 'RETURN 1 AS v');
  await run(page, 'RETURN 2 AS v');

  const labels = Array.from({ length: 101 }, (_, at) => `L${at + 100}`);
  await schema(page, labels);
  await reached(page, [
    'Refresh',
    'Close Schema',
    'Previous labels',
    'Next labels',
    ...labels.slice(0, 100).map(query),
    query('KNOWS'),
    'Write age at the cursor',
    'Statement',
  ]);
  await read(page, [
    ['.drawer h2', '--text'],
    ['.schema h3', '--text-2'],
    ['.schema p', '--text-2'],
    ['.schema-pages span', '--text-2'],
    ['.schema-pages button[aria-disabled="true"]', '--text-2'],
    ['.schema-pages button[aria-disabled="false"]', '--text'],
    ['.schema li button', '--text'],
  ]);
  // The walk left the drawer scrolled, with names under its header, whose colours axe cannot judge.
  await drawers(page).evaluate((drawer) => {
    drawer.scrollTop = 0;
  });
  await checked(page, 'the schema');

  await button(page, 'History').click();
  await reached(page, [
    'Close History',
    expect.stringContaining('RETURN 2'),
    expect.stringContaining('RETURN 1'),
    'Statement',
  ]);
  await checked(page, 'the history');

  await leave(page);
  await button(page, 'Saved').click();
  await reached(page, [
    'Close Saved',
    expect.stringMatching(/^two/),
    'Delete',
    expect.stringMatching(/^one/),
    'Delete',
    'Clear local data',
    'Statement',
  ]);
  await checked(page, 'the saved statements');
});

served('every stop of the parameters and of a refusal is seen', async ({ page, app: _ }) => {
  served.setTimeout(240_000);
  await button(page, 'Parameters').click();
  const types = ['null', 'boolean', 'integer', 'float', 'string', 'bytes', 'list', 'map'];
  const stops = [`Parameters ${types.length}`, 'Save statement'];
  for (const [at, type] of types.entries()) {
    const row = at + 1;
    await button(page, 'Add parameter').click();
    await page.getByLabel(`Name of parameter ${row}`, { exact: true }).fill(type);
    await page.getByLabel(`Type of parameter ${row}`, { exact: true }).selectOption(type);
    stops.push(`Name of parameter ${row}`, `Type of parameter ${row}`);
    if (type !== 'null') stops.push(`Value of parameter ${row}`);
    stops.push(`Remove parameter ${row}`);
  }
  stops.push('Add parameter');
  await reached(page, stops, stops[0]);
  await read(page, [
    ['.params thead th', '--text-2'],
    ['.params tbody th', '--text-2'],
    ['.params span', '--text-2'],
    ['.params small', '--text-2'],
    ['.params input', '--text'],
    ['.params select', '--text'],
    ['.params textarea', '--text'],
    ['.params button', '--text'],
    ['.params p', '--text-2'],
  ]);
  await checked(page, 'the parameters');

  // The integer row holds nothing: the press says so.
  await write(page, 'RETURN 1 AS v');
  await button(page, 'Run').click();
  await expect(page.getByText(/^Parameter 3:/)).toBeVisible();
  await read(page, [['.notice:not(:empty)', '--text-2']]);
  await checked(page, 'a parameter at fault');
  for (let row = types.length; row > 0; row--)
    await button(page, `Remove parameter ${row}`).click();
  await button(page, 'Parameters').click();

  for (let result = 1; result <= 6; result++) await run(page, 'RETURN 1 AS v');
  for (let result = 1; result <= 6; result++) await button(page, `Pin result ${result}`).click();
  await expect(page.locator('.pin-refused:not(:empty)')).toBeVisible();
  await read(page, [['.pin-refused:not(:empty)', '--text-2']]);
  await checked(page, 'a refused pin');
});

served('every stop of the dialogs is named and shows the focus', async ({ page, app: _ }) => {
  served.setTimeout(180_000);
  await run(page, 'RETURN 1 AS v');
  const asked: [string, unknown[]][] = [
    ['Save statement', ['Name', 'Cancel', 'Save']],
    ['Download result 1', [expect.stringContaining('CSV'), 'Cancel', 'Download 1 row']],
    ['Clear local data', ['Cancel', 'Clear local data']],
  ];
  for (const [opener, stops] of asked) {
    if (opener === 'Clear local data') await button(page, 'Saved').click();
    for (const colorScheme of SCHEMES) {
      await page.emulateMedia({ colorScheme });
      await button(page, opener).press('Enter');
      await expect(dialog(page)).toBeVisible();
      expect(await within(page), `${opener}, ${colorScheme}`).toEqual(stops);
      if (colorScheme === 'dark') await checked(page, opener);
      await page.keyboard.press('Escape');
      await expect(dialog(page)).toBeHidden();
    }
  }
});

served('a list of names that scrolls passes the checks', async ({ page, app: _ }) => {
  const labels = Array.from({ length: 12 }, (_, at) => `Label${at + 10}`);
  await schema(page, labels);
  await button(page, 'Close Schema').click();
  // The library takes no key for a moment after it opens, and the arrow then leaves the list: until
  // one is taken, the statement is typed again.
  await expect(async () => {
    await typed(page, 'MATCH (n:');
    await expect(options(page)).toHaveText(labels, { timeout: 2_000 });
    await page.keyboard.press('ArrowUp');
    await expect(options(page).last()).toHaveAttribute('aria-selected', 'true', { timeout: 500 });
  }).toPass();
  const list = page.getByRole('listbox', { name: 'Completions' });
  expect(await list.evaluate((each) => each.scrollTop)).toBeGreaterThan(0);
  // axe asks that a list that scrolls be reached by Tab, but for one that a combo box controls. This
  // one is worked the same way from the editor, which is a text box: the focus stays there and
  // points at the chosen name.
  await expect(editor(page)).toBeFocused();
  const chosen = await options(page).last().getAttribute('id');
  await expect(editor(page)).toHaveAttribute('aria-activedescendant', chosen ?? 'no id');
  await checked(
    page,
    'completion',
    { fromShadowDom: ['.top .ed > div:first-child', '.cm-tooltip-autocomplete'] },
    ['scrollable-region-focusable'],
  );
});

/** Whether the start of the focused line of the editor is what a pointer there would meet. */
const uncovered = (page: Page) =>
  page.evaluate(() => {
    const host = document.activeElement;
    const text = host?.shadowRoot?.activeElement?.getBoundingClientRect();
    if (!host || !text) return false;
    return document.elementFromPoint(text.left + 2, text.top + text.height / 2) === host;
  });

served('in a narrow window a drawer leaves what takes the focus', async ({ page, app: _ }) => {
  await run(page, 'RETURN 1 AS v');
  const entry = () => drawers(page).getByRole('button', { name: /RETURN 1/ });
  await schema(page, ['Person']);

  // Wide, the drawer is beside the page and stays.
  await page.setViewportSize({ width: 1440, height: 900 });
  await button(page, query('Person')).click();
  await expect(editor(page)).toBeFocused();
  await expect(drawers(page)).toHaveCount(1);
  await button(page, 'History').click();
  await entry().press('Tab');
  await expect(editor(page)).toBeFocused();
  await expect(drawers(page)).toHaveCount(1);

  // Become narrow with the focus on the page, the drawer goes; with the focus in it, it stays.
  await page.setViewportSize({ width: 800, height: 900 });
  await expect(drawers(page)).toHaveCount(0);
  await page.setViewportSize({ width: 1440, height: 900 });
  await button(page, 'History').click();
  await page.setViewportSize({ width: 800, height: 900 });
  await expect(drawers(page)).toBeFocused();
  await checked(page, 'a drawer over the page', '.drawer');
  await entry().click();
  await expect(drawers(page)).toHaveCount(0);
  await expect(editor(page)).toBeFocused();
  await button(page, 'Schema').click();
  await button(page, query('Person')).click();
  await expect(drawers(page)).toHaveCount(0);
  await expect(editor(page)).toBeFocused();

  await button(page, 'History').click();
  await entry().press('Tab');
  await expect(drawers(page)).toHaveCount(0);
  await expect(editor(page)).toBeFocused();
  expect(await uncovered(page)).toBe(true);
});

served(
  'in a narrow window a double click in a drawer presses nothing beneath it',
  async ({ page, app: _ }) => {
    await page.setViewportSize({ width: 800, height: 900 });
    // Enough entries that one of them lies over Run.
    for (let result = 0; result < 8; result++) await run(page, 'RETURN 1 AS v');
    const beneath = button(page, 'Run');
    const box = await beneath.boundingBox();
    if (!box) throw new Error('no Run button');
    const x = box.x + box.width / 2;
    await button(page, 'History').click();
    // At a height where an entry lies over it, and not the space between two.
    const y = await page.evaluate(
      ({ x, heights }) =>
        heights.find((y) => document.elementFromPoint(x, y)?.closest('.history button')),
      { x, heights: [0.5, 0.2, 0.8].map((part) => box.y + box.height * part) },
    );
    if (y === undefined) throw new Error('no entry over the Run button');

    await page.mouse.dblclick(x, y);
    await expect(drawers(page)).toHaveCount(0);
    await expect(editor(page)).toBeFocused();
    // Read once: a press of Run makes its card at once, and no wait is to outlast it.
    expect(await page.getByRole('article').count()).toBe(8);
    // The next press is its own.
    await beneath.click();
    await expect(page.getByRole('article')).toHaveCount(9);
  },
);

served('a double click that opens a dialog leaves the focus in it', async ({ page, app: _ }) => {
  await run(page, 'RETURN 1 AS v');
  const left = async (focus: () => Promise<void>) => {
    await focus();
    await page.keyboard.press('Escape');
    await expect(dialog(page)).toBeHidden();
  };
  await button(page, 'Save statement').dblclick();
  await left(() => expect(page.getByRole('textbox', { name: 'Name' })).toBeFocused());
  await button(page, 'Download result 1').dblclick();
  await left(() => expect(page.getByRole('radio', { name: 'CSV' })).toBeFocused());
  await button(page, 'Saved').click();
  await button(page, 'Clear local data').dblclick();
  await left(() => expect(dialog(page).getByRole('button', { name: 'Cancel' })).toBeFocused());
  await write(page, 'PROFILE RETURN 1');
  await button(page, 'Run').dblclick();
  await left(() => expect(dialog(page).getByRole('button', { name: 'Cancel' })).toBeFocused());
});

test('the second click of a pair turns neither switch nor theme back', async ({ page, app: _ }) => {
  const readOnly = page.getByRole('switch', { name: 'Read-only' });
  await readOnly.click();
  await expect(readOnly).toHaveAttribute('aria-checked', 'true');
  // The switch moves down as its sentence appears, so the second click of the pair is sent to it.
  await readOnly.dispatchEvent('click', { detail: 2 });
  await expect(readOnly).toHaveAttribute('aria-checked', 'true');
  await page.emulateMedia({ colorScheme: 'light' });
  await expect(themed(page)).toHaveAccessibleName('Use dark theme');
  await themed(page).dblclick();
  await expect(themed(page)).toHaveAccessibleName('Use light theme');
});
