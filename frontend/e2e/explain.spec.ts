/** Explain and Profile: what each sends, asks and changes, and a plan that came with a failure. */
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { encodeQueryHandle, encodeRequest } from '@grax/wire';
import { expect, type Page } from '@playwright/test';
import { OUTPUT } from '../scripts/outputs.ts';
import { test } from './app-page.ts';
import { editor, lines, paste } from './editor-page.ts';

const button = (page: Page, name: string) => page.getByRole('button', { name, exact: true });
const question = (page: Page) => page.getByRole('dialog', { name: 'Profile runs the statement' });
const readOnly = (page: Page) => page.getByRole('switch', { name: 'Read-only' });
const cards = (page: Page) => page.getByRole('article');
const newest = (page: Page) => cards(page).first();
const said = (page: Page) => newest(page).locator('div[role="status"] p');
const plan = (page: Page) => newest(page).getByRole('region', { name: /^Plan of result \d+$/ });
const label = () => `L${randomUUID().replaceAll('-', '')}`;

/** How many nodes the database holds under a label, asked past the page. */
async function stored(database: string, name: string) {
  const answer = await fetch(`${database}/query`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: encodeRequest({
      queryHandle: encodeQueryHandle(randomBytes(16)),
      statement: `MATCH (n:${name}) RETURN n`,
      mode: 'auto',
      requestedDeadline: null,
    }),
  });
  return (await answer.text()).split(`"${name}"`).length - 1;
}

async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
}

/** The newest card, which is of this statement, once it has ended so. */
async function ended(page: Page, statement: string, mark: string) {
  await expect(newest(page).locator('.statement')).toHaveText(statement);
  await expect(newest(page).getByRole('heading')).toHaveText(mark);
}

test('Explain changes nothing, in either mode, and leaves the text as it was', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  const statement = `CREATE (:${name})`;
  await write(page, statement);
  for (const [at, mode] of ['auto', 'read'].entries()) {
    if (mode === 'read') await readOnly(page).click();
    await button(page, 'Explain').click();
    await expect(cards(page)).toHaveCount(at + 1);
    await ended(page, `EXPLAIN ${statement}`, 'Complete');
    await expect(said(page)).toHaveText(['Plan only, nothing ran.']);
    await expect(plan(page).getByRole('listitem').first()).toBeVisible();
    await expect(question(page)).toHaveCount(0);
    expect(sent[at]).toMatchObject({ statement: `EXPLAIN ${statement}`, mode });
  }
  expect(sent).toHaveLength(2);
  expect(await lines(page)).toBe(statement);
  expect(await stored(database, name)).toBe(0);
  // Listed as sent, so that running one again from there changes nothing either.
  await button(page, 'History').click();
  const listed = page.getByRole('list', { name: 'Statements run on this page' });
  await expect(listed.getByRole('button')).toHaveCount(2);
  for (const at of [0, 1]) {
    await expect(listed.getByRole('button').nth(at)).toContainText(`EXPLAIN ${statement}`);
  }
  await write(page, 'RETURN 1');
  await listed.getByRole('button').first().click();
  expect(await lines(page)).toBe(`EXPLAIN ${statement}`);
  await button(page, 'Run').click();
  await expect(cards(page)).toHaveCount(3);
  await ended(page, `EXPLAIN ${statement}`, 'Complete');
  expect(await stored(database, name)).toBe(0);
});

test('Profile asks first: declined it sends nothing, accepted it runs once', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  const statement = `CREATE (:${name})`;
  await write(page, statement);
  await button(page, 'Profile').click();
  await expect(question(page)).toContainText('Any change it makes is saved. Read-only is off.');
  await question(page).getByRole('button', { name: 'Cancel' }).click();
  await expect(button(page, 'Profile')).toBeFocused();
  await expect(cards(page)).toHaveCount(0);
  expect(sent).toHaveLength(0);
  expect(await stored(database, name)).toBe(0);

  await button(page, 'Profile').click();
  await question(page).getByRole('button', { name: 'Run and measure' }).click();
  await ended(page, `PROFILE ${statement}`, 'Complete');
  await expect(said(page)).toHaveText(['The statement ran; any changes it made were committed.']);
  await expect(plan(page).getByRole('listitem').first()).toBeVisible();
  expect(sent).toHaveLength(1);
  expect(sent[0]).toMatchObject({ statement: `PROFILE ${statement}`, mode: 'auto' });
  expect(await lines(page)).toBe(statement);
  expect(await stored(database, name)).toBe(1);
});

test('read-only refuses a Profile of a write as it does one typed by hand', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  const statement = `CREATE (:${name})`;
  await readOnly(page).click();
  await write(page, `PROFILE ${statement}`);
  await button(page, 'Run').click();
  await ended(page, `PROFILE ${statement}`, 'Failed');
  await expect(said(page).first()).toBeVisible();
  const typed = await said(page).allTextContents();
  expect(typed.join(' ')).toContain('This run was read-only');

  await write(page, statement);
  await button(page, 'Profile').click();
  await expect(cards(page)).toHaveCount(2);
  await ended(page, `PROFILE ${statement}`, 'Failed');
  await expect(said(page)).toHaveText(typed);
  await expect(question(page)).toHaveCount(0);
  expect(sent.map(({ statement, mode }) => [statement, mode])).toEqual([
    [`PROFILE ${statement}`, 'read'],
    [`PROFILE ${statement}`, 'read'],
  ]);
  expect(await stored(database, name)).toBe(0);
});

test('parameters go with them, and no word is put twice', async ({ page, app: { bodies } }) => {
  await button(page, 'Parameters').click();
  await button(page, 'Add parameter').click();
  await page.getByLabel('Name of parameter 1', { exact: true }).fill('a');
  await page.getByLabel('Type of parameter 1', { exact: true }).selectOption('integer');
  await page.getByLabel('Value of parameter 1', { exact: true }).fill('42');
  const send = async (name: 'Explain' | 'Profile', text: string, as: string) => {
    const before = bodies.length;
    await write(page, text);
    await button(page, name).click();
    if (name === 'Profile') {
      await question(page).getByRole('button', { name: 'Run and measure' }).click();
    }
    await ended(page, as, 'Complete');
    expect(bodies).toHaveLength(before + 1);
    expect(bodies[before]).toContain(`"statement":${JSON.stringify(as)}`);
    expect(bodies[before]).toContain('"params":{"a":42}');
  };
  await send('Explain', 'RETURN $a', 'EXPLAIN RETURN $a');
  await send('Profile', 'RETURN $a', 'PROFILE RETURN $a');
  await send('Explain', 'explain RETURN $a', 'explain RETURN $a');
  await send('Profile', 'Profile RETURN $a', 'Profile RETURN $a');
});

test('the second click of a pair sends no second time, and answers nothing', async ({
  page,
  app: { sent },
}) => {
  await write(page, 'RETURN 1');
  await button(page, 'Explain').dblclick();
  await ended(page, 'EXPLAIN RETURN 1', 'Complete');
  expect(sent).toHaveLength(1);

  await button(page, 'Profile').dblclick();
  await expect(question(page)).toBeVisible();
  // Where the dialog's button lies under the pointer, the second click of the pair lands on it.
  const run = await question(page).getByRole('button', { name: 'Run and measure' }).boundingBox();
  if (!run) throw new Error('no button to run');
  await page.mouse.move(run.x + run.width / 2, run.y + run.height / 2);
  await page.mouse.down({ clickCount: 2 });
  await page.mouse.up({ clickCount: 2 });
  await expect(question(page)).toBeVisible();
  await question(page).getByRole('button', { name: 'Cancel' }).click();
  expect(sent).toHaveLength(1);
});

test('a held Enter explains once, and asks of a profile once', async ({ page, app: { sent } }) => {
  await write(page, 'RETURN 1');
  await button(page, 'Explain').focus();
  for (let again = 0; again < 4; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await ended(page, 'EXPLAIN RETURN 1', 'Complete');
  expect(sent).toHaveLength(1);
  await expect(cards(page)).toHaveCount(1);

  // The first opens the dialog, the second presses its Cancel, and no more asks again.
  await button(page, 'Profile').focus();
  for (let again = 0; again < 4; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(question(page)).toHaveCount(0);
  await expect(button(page, 'Profile')).toBeFocused();
  expect(sent).toHaveLength(1);
});

test('the time limit goes to a next line as one in a narrow window', async ({ page, app: _ }) => {
  await page.setViewportSize({ width: 800, height: 900 });
  const group = page.locator('.actions .limit');
  await expect(group.locator('> select, > label')).toHaveCount(2);
  const middle = async (selector: string) => {
    const box = await group.locator(selector).boundingBox();
    return box ? box.y + box.height / 2 : Number.NaN;
  };
  expect(Math.abs((await middle('label')) - (await middle('select')))).toBeLessThan(2);
  const folder = join(OUTPUT, 'screenshots');
  mkdirSync(folder, { recursive: true });
  await page.screenshot({ path: join(folder, 'explain-800.png') });
});

test('a plan that came with a failure is shown under the error', async ({ page, app: _ }) => {
  const message = 'The operation exceeded a configured resource limit.';
  const profile = { rows: 2, work: 3, time_coarse: '17000' };
  const step = { id: 0, name: 'Projection', args: [], children: [], profile };
  await page.route('**/query', (route) =>
    route.fulfill({
      status: 422,
      contentType: 'application/json',
      body: JSON.stringify({
        format_version: 3,
        code: 'RESOURCE_LIMIT',
        message,
        partial_plan: { segments: [step] },
      }),
    }),
  );
  const refused = `${message} (RESOURCE_LIMIT)`;
  const partial = 'The plan shows what was measured up to then.';
  const unknown =
    'This statement may or may not have changed data. Check the data before you run it again: a second run could write twice.';
  await write(page, 'RETURN 1');
  await button(page, 'Profile').click();
  await question(page).getByRole('button', { name: 'Run and measure' }).click();
  await ended(page, 'PROFILE RETURN 1', 'Outcome unknown');
  await expect(said(page)).toHaveText([refused, partial, unknown]);
  await expect(plan(page).getByRole('listitem')).toContainText('Projection');

  await readOnly(page).click();
  await button(page, 'Profile').click();
  await expect(cards(page)).toHaveCount(2);
  await ended(page, 'PROFILE RETURN 1', 'Failed');
  await expect(said(page)).toHaveText([refused, partial]);
  await expect(plan(page).getByRole('listitem')).toContainText('Projection');
  await newest(page).getByRole('tab', { name: 'JSON' }).click();
  await expect(newest(page).locator('.line').first()).toBeVisible();
});
