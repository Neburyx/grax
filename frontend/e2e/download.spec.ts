/** The download of a result: the files as they arrive, and the dialog that asks for them. */
import { randomBytes, randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { type Cell, decodeCell, encodeQueryHandle, encodeRequest } from '@grax/wire';
import { expect, type Page } from '@playwright/test';
import { test } from './app-page.ts';
import { editor, paste, readable } from './editor-page.ts';

/** Asks the database itself, past the page. */
async function ask(database: string, statement: string, params?: Map<string, Cell>) {
  const answer = await fetch(`${database}/query`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: encodeRequest({
      queryHandle: encodeQueryHandle(randomBytes(16)),
      statement,
      mode: 'auto',
      params,
      requestedDeadline: null,
    }),
  });
  expect(await answer.text()).toContain('"kind":"write"');
}
const label = () => `L${randomUUID().replaceAll('-', '')}`;

async function run(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
}
const heading = (page: Page, result: number) =>
  page.getByRole('article', { name: new RegExp(`^Result ${result},`) }).getByRole('heading');
const offer = (page: Page, result: number) =>
  page.getByRole('button', { name: `Download result ${result}`, exact: true });
const dialog = (page: Page) => page.getByRole('dialog', { name: /^Download result/ });
const press = (page: Page, name: string | RegExp) =>
  dialog(page).getByRole('button', { name }).click();
const format = (page: Page, name: 'CSV' | 'JSON') =>
  dialog(page).getByRole('radio', { name, exact: true });
const ROWS = /^Download [\d,]+ rows?$/;
const PARTIAL = 'This result is not complete. The file holds only what this page kept of it.';

/** Presses the dialog's button, and reads the file that arrives. */
async function take(page: Page) {
  const [file] = await Promise.all([page.waitForEvent('download'), press(page, ROWS)]);
  return { name: file.suggestedFilename(), bytes: readFileSync(await file.path()) };
}

/** Notes each address made for a file, and each given up, and when. */
const watchAddresses = (page: Page) =>
  page.evaluate(() => {
    const made: { address: string; at: number }[] = [];
    const freed: { address: string; at: number }[] = [];
    const { createObjectURL, revokeObjectURL } = URL;
    URL.createObjectURL = (of) => {
      const address = createObjectURL(of);
      made.push({ address, at: performance.now() });
      return address;
    };
    URL.revokeObjectURL = (address) => {
      freed.push({ address, at: performance.now() });
      revokeObjectURL(address);
    };
    Object.assign(window, { addresses: { made, freed } });
  });
type Noted = { address: string; at: number }[];
const addresses = (page: Page) =>
  page.evaluate(
    () => (window as unknown as { addresses: { made: Noted; freed: Noted } }).addresses,
  );

const int = (value: number | bigint): Cell => ({ type: 'int', value });
const float = (text: string): Cell => ({ type: 'float', text });
const LONG = `${'y'.repeat(20_000)}END`;

/** Each value, and the field it is in the CSV file. */
const VALUES: [Cell, string][] = [
  ['=1+1', "'=1+1"],
  ['+a', "'+a"],
  ['-b', "'-b"],
  ['@c', "'@c"],
  ['\td', `"'\td"`],
  ['\re', `"'\re"`],
  ['\nf', `"'\nf"`],
  ['\uFF1Dg', "'\uFF1Dg"],
  ['a,b', '"a,b"'],
  ['a;b', '"a;b"'],
  ['q"q', '"q""q"'],
  ['x\r\ny', '"x\r\ny"'],
  ['', '""'],
  [null, ''],
  [true, 'true'],
  [int(-7), '-7'],
  [int(9223372036854775807n), '9223372036854775807'],
  [int(-9223372036854775808n), '-9223372036854775808'],
  [float('1.0'), '1.0'],
  [float('0.0'), '0.0'],
  [float('-0'), '-0.0'],
  [float('1000.0'), '1000.0'],
  [float('nan'), 'NaN'],
  [float('-inf'), '-Infinity'],
  [{ type: 'bytes', value: new Uint8Array([0, 255]) }, 'bytes AP8='],
  [[int(1), float('-0'), 'x'], '"[1, -0.0, ""x""]"'],
  [{ type: 'map', entries: new Map([['a b', int(1)]]) }, '"{""a b"": 1}"'],
  [LONG, LONG],
];

test('both files hold the values of the result, and their addresses are given up', async ({
  page,
  database,
  app: { between },
}) => {
  test.setTimeout(120_000);
  const name = label();
  // A property that is not set reads as `null`.
  const set = VALUES.flatMap(([value], n) => (value === null ? [] : [[`p${n}`, value] as const]));
  await ask(
    database,
    `CREATE (:${name} {${set.map(([key]) => `${key}: $${key}`).join(', ')}})`,
    new Map(set),
  );
  const columns = VALUES.map((_, n) => `c${n}`);
  // A column's name that a spreadsheet would read as a formula, which no statement here spells.
  between.alter('"c0"', '"=c0"');
  columns[0] = '=c0';
  // The addresses are given up only after a while, which the page's clock is moved over.
  await page.clock.install();
  await watchAddresses(page);
  const returned = VALUES.map((_, n) => `s.p${n} AS c${n}`).join(', ');
  await run(page, `MATCH (s:${name}) SET s.seen = 1 RETURN ${returned}`);
  await expect(heading(page, 1)).toHaveText('Saved');

  await offer(page, 1).click();
  await expect(dialog(page)).toHaveAccessibleName('Download result 1');
  await expect(dialog(page)).toHaveAccessibleDescription('The file will hold 1 row.');
  await expect(format(page, 'CSV')).toBeChecked();
  await expect(format(page, 'CSV')).toBeFocused();
  await expect(format(page, 'CSV')).toHaveAccessibleDescription(
    /starts with =, \+, -, @, a tab or a line break.*gets a ' in front.*Numbers are not changed\./,
  );
  await expect(format(page, 'JSON')).toHaveAccessibleDescription(
    'Use JSON to keep every value and type exactly.',
  );
  // Nothing of the database's: no name of a column, no value, no statement.
  for (const text of ['=c0', '=1+1', 'MATCH', name]) {
    await expect(dialog(page)).not.toContainText(text);
  }

  const csv = await take(page);
  await expect(dialog(page)).toHaveCount(0);
  expect(csv.name).toBe('grax-result.csv');
  const header = columns.map((column) => (column === '=c0' ? "'=c0" : column)).join(',');
  const record = VALUES.map(([, field]) => field).join(',');
  expect(csv.bytes).toEqual(Buffer.from(`\uFEFF${header}\r\n${record}\r\n`));

  await offer(page, 1).click();
  // By the keyboard, from the one to the other.
  await page.keyboard.press('ArrowDown');
  await expect(format(page, 'JSON')).toBeChecked();
  const json = await take(page);
  expect(json.name).toBe('grax-result.json');
  expect(decodeCell(json.bytes.toString())).toStrictEqual({
    type: 'map',
    entries: new Map<string, Cell>([
      ['columns', columns],
      ['rows', [VALUES.map(([value]) => value)]],
    ]),
  });

  // Each opening begins with CSV.
  await offer(page, 1).click();
  await expect(format(page, 'CSV')).toBeChecked();
  await press(page, 'Cancel');

  const first = (await addresses(page)).made;
  const age = (of: number) =>
    page.evaluate((at) => performance.now() - at, first[of]?.at ?? Number.NaN);
  // To 40 s after the first file was asked for: none is given up.
  await page.clock.fastForward(Math.floor(40_000 - (await age(0))));
  expect((await addresses(page)).freed).toEqual([]);
  // And to 50 s after the second: both are.
  await page.clock.fastForward(Math.ceil(50_000 - (await age(1))));
  await expect.poll(async () => (await addresses(page)).freed.length).toBe(2);
  const { made, freed } = await addresses(page);
  expect(freed.map(({ address }) => address)).toEqual(made.map(({ address }) => address));
  // Not before the browser has had time to take the file.
  for (const [n, { at }] of freed.entries()) {
    expect(at - (made[n]?.at ?? Number.NaN)).toBeGreaterThanOrEqual(40_000);
  }
});

test('a cut result and one with rows dropped are said to be incomplete, and are whole files', async ({
  page,
  database,
  app: _,
}) => {
  test.setTimeout(240_000);
  const name = label();
  // One over what the page keeps; no one statement makes so many.
  for (let left = 10_001; left > 0; left -= 2_000) {
    await ask(database, `CREATE ${Array(Math.min(left, 2_000)).fill(`(:${name})`)}`);
  }
  const ends = [
    ['Cut', `MATCH (n:${name}) RETURN 7 AS v`],
    ['Saved', `MATCH (n:${name}) SET n.seen = 1 RETURN 7 AS v`],
  ] as const;
  for (const [n, [mark, statement]] of ends.entries()) {
    await run(page, statement);
    await expect(heading(page, n + 1)).toHaveText(mark, { timeout: 60_000 });
    await offer(page, n + 1).click();
    await expect(dialog(page)).toHaveAccessibleDescription(
      `The file will hold 10,000 rows. ${PARTIAL}`,
    );
    await expect(dialog(page).getByRole('button', { name: 'Download 10,000 rows' })).toBeVisible();
    // The bytes are counted as they are: a large file is not decoded.
    const csv = await take(page);
    expect(csv.bytes).toEqual(Buffer.from(`\uFEFFv\r\n${'7\r\n'.repeat(10_000)}`));
    await offer(page, n + 1).click();
    await format(page, 'JSON').check();
    const json = await take(page);
    const rows = `${'[7],\n'.repeat(9_999)}[7]\n`;
    expect(json.bytes).toEqual(Buffer.from(`{"columns":["v"],"rows":[\n${rows}]}\n`));
  }
});

test('a result that ended early is said to be incomplete, and its rows are in the file', async ({
  page,
  database,
  app: { between },
}) => {
  const name = label();
  await ask(database, `CREATE (:${name}), (:${name})`);
  // The server is not seen to fail after a row: its terminal is altered on the way.
  between.alter(
    '"kind":"clean","stats":{"rows_returned":2}',
    '"kind":"error","code":"TYPE_ERROR","message":"The operation encountered an incompatible value type."',
  );
  await run(page, `MATCH (n:${name}) RETURN 7 AS v`);
  await expect(heading(page, 1)).toHaveText('Ended early');
  await offer(page, 1).click();
  await expect(dialog(page)).toHaveAccessibleDescription(`The file will hold 2 rows. ${PARTIAL}`);
  const csv = await take(page);
  expect(csv.bytes).toEqual(Buffer.from('\uFEFFv\r\n7\r\n7\r\n'));
});

test('only an ended result with rows is offered', async ({ page, app: { between } }) => {
  between.set('hold');
  await run(page, `CREATE (:${label()}) RETURN 1 AS v`);
  await expect.poll(between.held).toBe(1);
  await expect(heading(page, 1)).toHaveText('Running');
  await expect(page.getByRole('button', { name: /^Download/ })).toHaveCount(0);
  between.set('pass');
  between.release();
  await expect(offer(page, 1)).toBeVisible();
  // The second click of a pair, sent by itself: it asks nothing.
  await offer(page, 1).dispatchEvent('click', { detail: 2 });
  await expect(dialog(page)).toHaveCount(0);
  await run(page, `CREATE (:${label()})`);
  await expect(heading(page, 2)).toHaveText('Saved');
  await expect(offer(page, 2)).toHaveCount(0);
});

test('closing gives the focus to the button that asked, or to Run once its card is gone', async ({
  page,
  app: _,
}) => {
  const runButton = page.getByRole('button', { name: 'Run', exact: true });
  const closings = [
    () => press(page, 'Cancel'),
    () => page.keyboard.press('Escape'),
    () => take(page),
  ];
  for (const [n, close] of closings.entries()) {
    const result = n + 1;
    await run(page, `CREATE (:${label()}) RETURN 1 AS v`);
    await offer(page, result).click();
    await close();
    await expect(dialog(page)).toHaveCount(0);
    await expect(offer(page, result)).toBeFocused();

    await offer(page, result).click();
    await expect(dialog(page)).toBeVisible();
    // The card goes while the dialog is open: the press is made past it, as the dialog bars a user's.
    await page
      .locator(`button[aria-label="Close result ${result}"]`)
      .evaluate((button: HTMLElement) => button.click());
    await expect(page.getByRole('article')).toHaveCount(0);
    // What was asked about is still there to take.
    await expect(dialog(page)).toHaveAccessibleName(`Download result ${result}`);
    const file = await close();
    if (file) expect(file.bytes).toEqual(Buffer.from('\uFEFFv\r\n1\r\n'));
    await expect(dialog(page)).toHaveCount(0);
    await expect(runButton).toBeFocused();
  }
});

test('a key held on the dialog’s button downloads once and leaves it closed', async ({
  page,
  app: _,
}) => {
  await run(page, `CREATE (:${label()}) RETURN 1 AS v`);
  await watchAddresses(page);
  await offer(page, 1).click();
  await dialog(page).getByRole('button', { name: ROWS }).focus();
  await page.keyboard.down('Enter');
  await expect(offer(page, 1)).toBeFocused();
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(dialog(page)).toHaveCount(0);
  expect((await addresses(page)).made).toHaveLength(1);
});

test('a second press while the file is made asks nothing, and a Cancel drops it', async ({
  page,
  app: _,
}) => {
  await run(page, `CREATE (:${label()}) RETURN 1 AS v`);
  await watchAddresses(page);
  await expect(offer(page, 1)).toBeVisible();
  const download = () => dialog(page).getByRole('button', { name: ROWS });

  await offer(page, 1).click();
  // Both presses in one task, so that the file is not yet made at the second.
  const asked = await download().evaluate(async (button: HTMLElement) => {
    button.click();
    await Promise.resolve();
    const said = button.closest('dialog')?.querySelector('[role="status"]')?.textContent;
    const disabled = button.getAttribute('aria-disabled');
    button.click();
    return [said, disabled];
  });
  expect(asked).toEqual(['Making the file…', 'true']);
  await expect(dialog(page)).toHaveCount(0);
  // A later timer than any the second press could have set.
  await page.evaluate(() => new Promise((done) => setTimeout(done, 500)));
  expect((await addresses(page)).made).toHaveLength(1);

  await offer(page, 1).click();
  await download().dblclick();
  await expect(dialog(page)).toHaveCount(0);
  expect((await addresses(page)).made).toHaveLength(2);
  await expect(page.getByRole('article')).toHaveCount(1);

  await offer(page, 1).click();
  await download().evaluate((button: HTMLElement) => {
    button.click();
    const cancel = button.previousElementSibling as HTMLElement;
    cancel.click();
  });
  await expect(dialog(page)).toHaveCount(0);
  await page.evaluate(() => new Promise((done) => setTimeout(done, 500)));
  expect((await addresses(page)).made).toHaveLength(2);
});

test('a file that cannot be made is said, and the dialog stays to try again', async ({
  page,
  app: _,
}) => {
  await run(page, `CREATE (:${label()}) RETURN 1 AS v`);
  await offer(page, 1).click();
  await page.evaluate(() => {
    const { createObjectURL } = URL;
    URL.createObjectURL = () => {
      URL.createObjectURL = createObjectURL;
      throw new Error('refused');
    };
  });
  const download = dialog(page).getByRole('button', { name: ROWS });
  await download.click();
  await expect(dialog(page).getByRole('status')).toHaveText('The file could not be made.');
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [['.making', '--text-2']]);
  }
  await expect(download).toHaveAttribute('aria-disabled', 'false');
  await expect(download).toBeFocused();
  const file = await take(page);
  expect(file.bytes).toEqual(Buffer.from('\uFEFFv\r\n1\r\n'));
  await expect(dialog(page)).toHaveCount(0);
});

test('the dialog can be read in both themes', async ({ page, database, app: _ }) => {
  test.setTimeout(240_000);
  const name = label();
  for (let left = 10_001; left > 0; left -= 2_000) {
    await ask(database, `CREATE ${Array(Math.min(left, 2_000)).fill(`(:${name})`)}`);
  }
  await run(page, `MATCH (n:${name}) RETURN 7 AS v`);
  await expect(heading(page, 1)).toHaveText('Cut', { timeout: 60_000 });
  await offer(page, 1).click();
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [
      ['dialog[open] h2', '--text'],
      ['dialog[open] .partial', '--text'],
      ['dialog[open] .choice b', '--text'],
      // The chosen one stands on its own ground.
      ['dialog[open] .choice:first-of-type .about', '--text-2'],
      ['dialog[open] .choice .about', '--text-2'],
    ]);
  }
});
