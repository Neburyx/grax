/**
 * What feeds and keeps statements, against text that would be markup: it is drawn as text, and the
 * page gains nothing that could load, run or lead somewhere.
 */
import { expect, type Page } from '@playwright/test';
import { test as withConsole } from './app-page.ts';
import { editor, lines, paste, test as shell } from './editor-page.ts';
import { ALL, CORPUS, reach, shown } from './reach.ts';

shell('the drawers add no link and break no rule of the policy', async ({ page, app }) => {
  for (const name of ['Schema', 'History', 'Saved']) {
    await page.getByRole('button', { name, exact: true }).click();
    await expect(page.getByRole('complementary', { name })).toBeVisible();
    await expect(page.getByRole('link')).toHaveCount(0);
  }
  expect(app.violations).toEqual([]);
});

/**
 * The console with its database; `inert` says that the text in it is still only text. The policy and
 * the page's errors are judged by the console's own fixture, at the end.
 */
const test = withConsole.extend<{ asked: string[]; inert: () => Promise<void> }>({
  // Listening before the page is loaded.
  asked: [
    async ({ page }, use) => {
      const asked: string[] = [];
      page.context().on('request', (request) => asked.push(new URL(request.url()).origin));
      await use(asked);
    },
    { auto: true },
  ],
  inert: async ({ page, app: _, asked }, use) => {
    const empty = await reach(page);
    await use(async () => {
      expect(await reach(page)).toEqual(empty);
      expect([...new Set(asked)]).toEqual([new URL(page.url()).origin]);
    });
  },
});

/** Characters that draw as nothing or break a text off, which the shared corpus has none of. */
const UNSEEN = 'a\u0000b\u001bc\u200bd';
/** As the page draws it, these escaped too. */
const drawn = (text: string) =>
  shown(text)
    .replaceAll('\u0000', '\\u0000')
    .replaceAll('\u001b', '\\u001B')
    .replaceAll('\u200b', '\\u200B');
/** A name that is markup, reorders what is after it and holds what cannot be seen. */
const NAMED = `${CORPUS[0]}\u202e ${UNSEEN}`;
/** What the one statement returns: with a space of no width, which a server takes in a string. */
const VALUE = `${ALL} x\u200by`;
const STATEMENT = `RETURN '${VALUE}' AS v`;

const button = (page: Page, name: string) => page.getByRole('button', { name, exact: true });
const card = (page: Page) => page.getByRole('article').first();
const drawer = (page: Page, name: string) => page.getByRole('complementary', { name });
const dialog = (page: Page, name: string) => page.getByRole('dialog', { name });

async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
}

async function run(page: Page, statement: string) {
  await write(page, statement);
  await button(page, 'Run').click();
  await expect(card(page).getByRole('heading')).toHaveText('Complete');
}

/** Saves what is in the editor under the hostile name. */
async function save(page: Page) {
  await button(page, 'Save statement').click();
  const field = dialog(page, 'Save statement').getByRole('textbox', { name: 'Name' });
  await field.fill(NAMED);
  await expect(field).toHaveValue(NAMED);
  await dialog(page, 'Save statement').getByRole('button', { name: 'Save', exact: true }).click();
  await expect(dialog(page, 'Save statement')).toBeHidden();
}

test('hostile schema names are text in all three lists, and none is offered', async ({
  page,
  inert,
}) => {
  const kinds = [
    ['Labels', 'Writable'],
    ['Relationship types', 'WRITES'],
    ['Property keys', 'writable'],
  ] as const;
  const [labels = [], relationship_types = [], property_keys = []] = kinds.map(([, name]) => [
    ...CORPUS,
    UNSEEN,
    name,
  ]);
  await page.route('**/schema', (route) =>
    route.fulfill({
      contentType: 'application/json',
      body: JSON.stringify({ format_version: 3, labels, relationship_types, property_keys }),
    }),
  );
  await button(page, 'Schema').click();
  await drawer(page, 'Schema').getByRole('button', { name: 'Refresh' }).click();
  for (const [kind, name] of kinds) {
    const list = drawer(page, 'Schema').getByRole('list', { name: kind, exact: true });
    await expect(list.getByRole('listitem')).toHaveText([
      ...[...CORPUS, UNSEEN].map((text) => `${drawn(text)} cannot be written in a statement`),
      name,
    ]);
    // Each in a box of its own direction.
    await expect(list.locator('bdi')).toHaveText([...CORPUS, UNSEEN, name].map(drawn));
    await expect(list.getByRole('button')).toHaveText([name]);
  }
  await inert();

  const offered = page.getByRole('listbox', { name: 'Completions' }).getByRole('option');
  for (const [typed, name] of [
    ['MATCH ()-[:', 'WRITES'],
    ['MATCH (n) RETURN n.', 'writable'],
  ] as const) {
    await editor(page).click();
    await page.keyboard.press('Escape');
    await page.keyboard.press('ControlOrMeta+a');
    await page.keyboard.press('Backspace');
    await expect(offered).toHaveCount(0);
    await page.keyboard.type(typed);
    await expect(offered).toHaveText([name]);
    await inert();
  }
});

test('one statement is text in every place that keeps it', async ({ page, inert }) => {
  await run(page, STATEMENT);
  await expect(card(page).locator('pre .statement')).toHaveText(drawn(STATEMENT));
  await expect(card(page).locator('tbody td .cell')).toHaveText([drawn(VALUE)]);
  await inert();

  await button(page, 'Pin result 1').click();
  await expect(button(page, 'Unpin result 1')).toBeVisible();
  await expect(card(page).locator('pre .statement')).toHaveText(drawn(STATEMENT));
  await inert();

  await button(page, 'History').click();
  const listed = drawer(page, 'History').getByRole('listitem');
  await expect(listed).toHaveCount(1);
  await expect(listed).toContainText(drawn(STATEMENT));
  await inert();

  await save(page);
  await button(page, 'Saved').click();
  const saved = drawer(page, 'Saved');
  await expect(saved.locator('.saved-title bdi')).toHaveText(drawn(NAMED));
  await expect(saved.locator('.saved-statement')).toHaveText(drawn(STATEMENT));
  await expect(saved.locator('.saved-statement bdi')).toContainText(drawn(VALUE));
  await inert();

  await write(page, 'draft');
  await expect.poll(() => lines(page)).toBe('draft');
  await saved.locator('.saved-use').click();
  await expect.poll(() => lines(page)).toBe(drawn(STATEMENT));
  await inert();

  await saved.locator('.saved-delete').click();
  await expect(saved.getByRole('listitem')).toHaveCount(0);
  await inert();
});

test('the dialogs say nothing of hostile data', async ({ page, app: { between }, inert }) => {
  const column = CORPUS[0] ?? '';
  between.alter('"Cmark"', JSON.stringify(column));
  await run(page, `RETURN '${ALL}' AS Cmark`);
  await expect(card(page).locator('thead th .cell')).toHaveText(['Row', column]);
  await expect(card(page).locator('tbody td .cell')).toHaveText([shown(ALL)]);
  await save(page);
  await write(page, ALL);
  await expect.poll(() => lines(page)).toBe(shown(ALL));

  /** Judged once the dialog is there, and then left. */
  const silent = async (name: string) => {
    const asked = dialog(page, name);
    await expect(asked).toBeVisible();
    for (const text of CORPUS) {
      await expect(asked).not.toContainText(text);
      await expect(asked).not.toContainText(shown(text));
    }
    // Nor a part of one, as a text that is cut or spelled otherwise would leave.
    for (const part of ['pwned', 'example.invalid', 'gpj']) {
      await expect(asked).not.toContainText(part);
    }
    await inert();
    await asked.getByRole('button', { name: 'Cancel' }).click();
    await expect(asked).toBeHidden();
  };

  await button(page, 'Download result 1').click();
  await expect(dialog(page, 'Download result 1')).toHaveAccessibleDescription(
    'The file will hold 1 row.',
  );
  await silent('Download result 1');

  await button(page, 'Save statement').click();
  await silent('Save statement');

  await button(page, 'Saved').click();
  await expect(drawer(page, 'Saved').locator('.saved-title bdi')).toHaveText(drawn(NAMED));
  await button(page, 'Clear local data').click();
  await silent('Clear local data?');
});

test('a hostile parameter is not echoed when refused, and is text once sent', async ({
  page,
  app: { bodies },
  inert,
}) => {
  const field = (what: 'Name' | 'Type' | 'Value') =>
    page.getByLabel(`${what} of parameter 1`, { exact: true });
  const refused = async (said: string) => {
    await button(page, 'Run').click();
    await expect(page.getByText(/^Parameter 1:/)).toHaveText(said);
    expect(bodies).toEqual([]);
    await inert();
  };
  await write(page, 'RETURN $a AS v');
  await button(page, 'Parameters').click();
  await button(page, 'Add parameter').click();
  await field('Name').fill('<img src=x>');
  await field('Type').selectOption('integer');
  await field('Value').fill('1');
  await refused('Parameter 1: a name is letters, digits and _, and does not begin with a digit.');
  await expect(field('Name')).toHaveValue('<img src=x>');

  await field('Name').fill('a');
  await field('Value').fill(ALL);
  await refused(
    'Parameter 1: an integer is digits, from -9223372036854775808 to 9223372036854775807.',
  );
  // The user's own text, in a field, which has no way to escape it.
  await expect(field('Value')).toHaveValue(ALL);

  await field('Type').selectOption('string');
  await field('Value').fill(ALL);
  await expect(field('Value')).toHaveValue(ALL);
  await button(page, 'Run').click();
  await expect(card(page).locator('tbody td .cell')).toHaveText([shown(ALL)]);
  expect(bodies).toHaveLength(1);
  expect(bodies[0]).toContain(`"params":{"a":${JSON.stringify(ALL)}}`);
  await inert();
});
