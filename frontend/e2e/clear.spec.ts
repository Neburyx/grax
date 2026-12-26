/** Clearing what the page keeps, and what that is. */
import { randomBytes } from 'node:crypto';
import { encodeQueryHandle, encodeRequest } from '@grax/wire';
import { type BrowserContext, expect, type Page } from '@playwright/test';
import { APP } from '../scripts/outputs.ts';
import { test } from './app-page.ts';
import { editor, paste, readable } from './editor-page.ts';
import { staticServer } from './static-server.ts';

const CLEARED = 'Local data cleared.';
const NOT_CLEARED =
  'History is cleared. The browser did not let the page clear all it has stored: delete the data of this site in the browser’s settings.';
const NOTHING_SAVED = 'Nothing saved yet. Write a statement and choose Save.';
const NOTHING_RUN = 'Nothing listed. Statements you run from now on are listed here.';
const EMPTY = {
  local: {},
  session: {},
  cookie: '',
  databases: [],
  caches: [],
  address: '',
  state: null,
  name: '',
};

const button = (page: Page, name: string) => page.getByRole('button', { name, exact: true });
const drawer = (page: Page, name: string) => page.getByRole('complementary', { name });
const entries = (page: Page) =>
  page.getByRole('list', { name: 'Saved statements' }).locator('.saved-use');
const opener = (page: Page) => drawer(page, 'Saved').getByRole('button', { name: CLEAR });
const CLEAR = 'Clear local data';
const dialog = (page: Page) => page.getByRole('dialog', { name: 'Clear local data?' });
const confirm = (page: Page) => dialog(page).getByRole('button', { name: CLEAR });
const cancel = (page: Page) => dialog(page).getByRole('button', { name: 'Cancel' });
const said = (page: Page) => page.locator('.clear-data > [role="status"]');
const readOnly = (page: Page) => page.getByRole('switch', { name: 'Read-only' });
const card = (page: Page) => page.getByRole('article').first();
const listOf = (...queries: [name: string, statement: string][]) =>
  JSON.stringify({ v: 1, queries: queries.map(([name, statement]) => ({ name, statement })) });

/** Everything a page of this origin can have left behind. */
const kept = (page: Page) =>
  page.evaluate(async () => ({
    local: { ...localStorage },
    session: { ...sessionStorage },
    cookie: document.cookie,
    databases: (await indexedDB.databases()).map(({ name }) => name),
    caches: await caches.keys(),
    // Not stores, but each outlives a reload.
    address: location.search + location.hash,
    state: history.state,
    name: window.name,
  }));

async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
}

async function run(page: Page, statement: string) {
  const results = await page.getByRole('article').count();
  await write(page, statement);
  await button(page, 'Run').click();
  // The new one, not an earlier one that had already ended.
  await expect(page.getByRole('article')).toHaveCount(results + 1);
  await expect(card(page).getByRole('heading')).toHaveText('Complete');
}

async function save(page: Page, statement: string, name: string) {
  await write(page, statement);
  await button(page, 'Save statement').click();
  const asked = page.getByRole('dialog', { name: 'Save statement' });
  await asked.getByRole('textbox', { name: 'Name' }).fill(name);
  await asked.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(asked).toBeHidden();
}

async function ready(page: Page) {
  await expect(page.locator('html[data-ready]')).toHaveCount(1);
}

/** Every write to either store from the next load on, a later removal notwithstanding. */
async function logWrites(page: Page) {
  await page.addInitScript(() => {
    const written: [string, string, string][] = [];
    const set = Storage.prototype.setItem;
    Storage.prototype.setItem = function (key, value) {
      written.push([this === localStorage ? 'local' : 'session', key, String(value)]);
      set.call(this, key, value);
    };
    Object.assign(window, { written });
  });
  await page.reload();
  await ready(page);
}
const writes = (page: Page) =>
  page.evaluate(() => (window as unknown as { written: [string, string, string][] }).written);

/** Past the page. */
async function ask(database: string, statement: string) {
  const queryHandle = encodeQueryHandle(randomBytes(16));
  const answer = await fetch(`${database}/query`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: encodeRequest({ queryHandle, statement, mode: 'auto', framing: 'json' }),
  });
  expect(await answer.text()).toContain('"kind":"write"');
}

test('nothing offers to clear while no drawer is open', async ({ page, app: _ }) => {
  await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
  await expect(page.getByRole('button', { name: /^Clear local data/ })).toHaveCount(0);
});

test('stores saved statements and the two choices, and no result', async ({
  page,
  app: _,
  database,
}) => {
  await page.emulateMedia({ colorScheme: 'light' });
  await ask(database, "CREATE (:Planted {v: 'only-in-the-database'})");
  await logWrites(page);
  await run(page, 'MATCH (n:Planted) RETURN n.v AS v');
  // The value has reached the page, so that its absence from the stores says something.
  await expect(card(page)).toContainText('only-in-the-database');
  await run(page, "RETURN 'run-and-not-saved' AS v");
  await save(page, 'MATCH (n:Planted) RETURN n.v AS v', 'planted');
  await button(page, 'Use dark theme').click();
  await readOnly(page).click();

  const list = listOf(['planted', 'MATCH (n:Planted) RETURN n.v AS v']);
  const stored = {
    ...EMPTY,
    local: { saved: list },
    session: { theme: 'dark', 'read-only': 'on' },
  };
  expect(await kept(page)).toEqual(stored);
  expect(await writes(page)).toEqual([
    ['local', 'saved', list],
    ['session', 'theme', 'dark'],
    ['session', 'read-only', 'on'],
  ]);
  expect(await page.context().cookies()).toEqual([]);
  await page.reload();
  await ready(page);
  expect(await kept(page)).toEqual(stored);
});

/** Needs the parameter panel. */
test('stores no parameter value', async ({ page, app }) => {
  const value = '918273645546372819';
  await logWrites(page);
  await button(page, 'Parameters').click();
  await button(page, 'Add parameter').click();
  await page.getByLabel('Name of parameter 1', { exact: true }).fill('planted');
  await page.getByLabel('Type of parameter 1', { exact: true }).selectOption('integer');
  await page.getByLabel('Value of parameter 1', { exact: true }).fill(value);
  await run(page, 'RETURN $planted AS v');
  // It was sent and shown.
  expect(app.bodies.join()).toContain(value);
  await expect(card(page)).toContainText(value);
  await save(page, 'RETURN $planted AS v', 'with a parameter');
  await button(page, 'History').click();

  const list = listOf(['with a parameter', 'RETURN $planted AS v']);
  const stored = { ...EMPTY, local: { saved: list } };
  expect(await kept(page)).toEqual(stored);
  expect(await writes(page)).toEqual([['local', 'saved', list]]);
  await page.reload();
  await ready(page);
  expect(await kept(page)).toEqual(stored);
});

test('clears what is stored and the history, once it is confirmed', async ({ page, app: _ }) => {
  await page.emulateMedia({ colorScheme: 'light' });
  await run(page, 'RETURN 1 AS v');
  await save(page, 'RETURN 1', 'one');
  await save(page, 'RETURN 2', 'two');
  await button(page, 'Use dark theme').click();
  await readOnly(page).click();
  await button(page, 'Saved').click();
  const before = await kept(page);

  await opener(page).click();
  await expect(cancel(page)).toBeFocused();
  await expect(dialog(page).locator('p')).toHaveText([
    'This deletes 2 saved statements and this page’s history. It cannot be undone. The database is not touched.',
    'Everything stored for this address and port goes, the theme and Read-only choices of this tab included. Results, parameters and the editor stay, and the theme and Read-only stay as they are until this page is reloaded: then the theme follows the system and Read-only is off.',
    'Other open tabs keep their history and results until they are closed.',
  ]);
  await cancel(page).click();
  await expect(dialog(page)).toBeHidden();
  await opener(page).click();
  // Shuts the dialog, and not the drawer under it.
  await page.keyboard.press('Escape');
  await expect(dialog(page)).toBeHidden();
  await expect(drawer(page, 'Saved')).toBeVisible();
  expect(await kept(page)).toEqual(before);

  await opener(page).click();
  await confirm(page).click();
  await expect(dialog(page)).toBeHidden();
  await expect(opener(page)).toBeFocused();
  await expect(said(page)).toHaveText(CLEARED);
  await expect(page.getByText(NOTHING_SAVED)).toBeVisible();
  expect(await kept(page)).toEqual(EMPTY);
  // What is on the screen stays.
  await expect(card(page).getByRole('heading')).toHaveText('Complete');
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark');
  await expect(button(page, 'Use light theme')).toBeVisible();
  await expect(readOnly(page)).toBeChecked();
  // With the next run the page publishes its results again, and the first is not listed again.
  await run(page, 'RETURN 3 AS v');
  await button(page, 'History').click();
  await expect(
    page.getByRole('list', { name: 'Statements run on this page' }).getByRole('button'),
  ).toHaveText([/RETURN 3 AS v$/]);
  // As the dialog said.
  await page.reload();
  await ready(page);
  await expect(page.locator('html')).not.toHaveAttribute('data-theme');
  await expect(readOnly(page)).not.toBeChecked();
});

test('takes neither the second click of a pair nor a held key', async ({ page, app: _ }) => {
  await save(page, 'RETURN 1', 'one');
  await button(page, 'Saved').click();
  // The entry goes at the first click, and what is under the pointer then gets the second.
  await button(page, 'Delete one').dblclick();
  await expect(entries(page)).toHaveCount(0);
  await expect(dialog(page)).toBeHidden();
  await opener(page).dispatchEvent('click', { detail: 2 });
  await expect(dialog(page)).toBeHidden();

  await save(page, 'RETURN 2', 'two');
  // Held, the key repeats on Cancel, where the dialog starts.
  await opener(page).focus();
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(dialog(page)).toBeVisible();
  await expect(cancel(page)).toBeFocused();
  await confirm(page).dispatchEvent('click', { detail: 2 });
  await expect(dialog(page)).toBeVisible();
  await expect(entries(page)).toHaveCount(1);
  // Held on the confirming button, it repeats on the one that opened the dialog.
  await confirm(page).focus();
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(said(page)).toHaveText(CLEARED);
  await expect(opener(page)).toBeFocused();
  await expect(dialog(page)).toBeHidden();
});

test('says what could not be cleared, and clears the rest', async ({ page, app: _ }) => {
  await page.addInitScript(() => {
    const { clear, removeItem } = Storage.prototype;
    const refuse = (store: Storage) => {
      if (store === localStorage) throw new DOMException('refused', 'SecurityError');
    };
    Storage.prototype.clear = function () {
      refuse(this);
      clear.call(this);
    };
    Storage.prototype.removeItem = function (key) {
      refuse(this);
      removeItem.call(this, key);
    };
  });
  await page.reload();
  await ready(page);
  await run(page, 'RETURN 1 AS v');
  await save(page, 'RETURN 1', 'one');
  await readOnly(page).click();
  await button(page, 'Saved').click();
  await opener(page).click();
  await confirm(page).click();
  await expect(said(page)).toHaveText(NOT_CLEARED);
  await expect(entries(page)).toHaveText(['one RETURN 1']);
  expect(await kept(page)).toEqual({ ...EMPTY, local: { saved: listOf(['one', 'RETURN 1']) } });
  await button(page, 'History').click();
  await expect(page.getByText(NOTHING_RUN)).toBeVisible();
});

test('empties the saved list of another tab, which keeps its history and its Read-only', async ({
  page,
  app: _,
}) => {
  await save(page, 'RETURN 1', 'one');
  const other = await page.context().newPage();
  await other.goto(new URL(page.url()).origin);
  await ready(other);
  await readOnly(other).click();
  await expect(readOnly(other)).toBeChecked();
  await run(other, 'RETURN 2 AS v');
  await button(other, 'Saved').click();
  await expect(entries(other)).toHaveCount(1);
  await button(page, 'Saved').click();
  await opener(page).click();
  await confirm(page).click();
  await expect(other.getByText(NOTHING_SAVED)).toBeVisible();
  await button(other, 'History').click();
  await expect(
    other.getByRole('list', { name: 'Statements run on this page' }).getByRole('button'),
  ).toHaveCount(1);
  await expect(readOnly(other)).toBeChecked();
  expect(await kept(other)).toEqual({ ...EMPTY, session: { 'read-only': 'on' } });
  await other.close();
});

test('keeps saved statements over a restart of the browser, for this port alone', async ({
  page,
  app: _,
  playwright,
}, info) => {
  const { origin } = new URL(page.url());
  const profile = info.outputPath('profile');
  const errors: string[] = [];
  let context: BrowserContext | undefined;
  /** The browser started again on the same profile. */
  const restart = async () => {
    await context?.close();
    context = await playwright.chromium.launchPersistentContext(profile, {
      serviceWorkers: 'block',
    });
    const tab = context.pages()[0] ?? (await context.newPage());
    tab.on('pageerror', (error) => errors.push(error.message));
    await tab.goto(origin);
    await ready(tab);
    return tab;
  };
  const elsewhere = await staticServer(APP);
  try {
    let tab = await restart();
    await run(tab, 'RETURN 2 AS v');
    await save(tab, 'RETURN 1', 'one');
    await tab.evaluate(() => sessionStorage.setItem('theme', 'dark'));

    tab = await restart();
    // The tab's store went with the browser: this was a restart, not a reload.
    expect(await kept(tab)).toEqual({ ...EMPTY, local: { saved: listOf(['one', 'RETURN 1']) } });
    await button(tab, 'Saved').click();
    await expect(entries(tab)).toHaveText(['one RETURN 1']);
    await button(tab, 'History').click();
    await expect(tab.getByText(NOTHING_RUN)).toBeVisible();

    await tab.goto(elsewhere.origin);
    await ready(tab);
    expect(await kept(tab)).toEqual(EMPTY);
    await button(tab, 'Saved').click();
    await expect(tab.getByText(NOTHING_SAVED)).toBeVisible();

    await tab.goto(origin);
    await ready(tab);
    await button(tab, 'Saved').click();
    await opener(tab).click();
    await confirm(tab).click();
    await expect(said(tab)).toHaveText(CLEARED);
    tab = await restart();
    expect(await kept(tab)).toEqual(EMPTY);
    expect([elsewhere.violations, errors]).toEqual([[], []]);
  } finally {
    await context?.close();
    await elsewhere.close();
  }
});

for (const scheme of ['light', 'dark'] as const) {
  test(`asks and answers readably in the ${scheme} theme`, async ({ page, app: _ }) => {
    await page.emulateMedia({ colorScheme: scheme });
    await button(page, 'Saved').click();
    await opener(page).click();
    // In the dialog's own colour, not the drawer's quieter one.
    await readable(page, [['dialog[open] > div > p', '--text']]);
    await confirm(page).click();
    await readable(page, [['.clear-data > p', '--text-2']]);
  });
}
