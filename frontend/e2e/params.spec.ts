/** A statement's parameters: what is typed is what the server gets, or nothing is sent. */
import { expect, type Page } from '@playwright/test';
import { test } from './app-page.ts';
import { editor, paste } from './editor-page.ts';

const button = (page: Page, name: string) => page.getByRole('button', { name, exact: true });
const notice = (page: Page, text: string) => page.getByText(text, { exact: true });
const field = (page: Page, what: 'Name' | 'Type' | 'Value', at: number) =>
  page.getByLabel(`${what} of parameter ${at}`, { exact: true });
const question = (page: Page) => page.getByRole('dialog', { name: 'Profile runs the statement' });
const newest = (page: Page) => page.getByRole('article').first();
const cells = (page: Page) => newest(page).locator('td[data-column]');

async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
}

/** Adds a row after those there are, the panel being open. */
async function parameter(page: Page, at: number, name: string, type: string, value?: string) {
  await button(page, 'Add parameter').click();
  await field(page, 'Name', at).fill(name);
  await field(page, 'Type', at).selectOption(type);
  if (value === undefined) return;
  if (type === 'boolean') await field(page, 'Value', at).selectOption(value);
  else await field(page, 'Value', at).fill(value);
}

/** Sets a long value by script, as filling a field with thousands of lines takes minutes. */
const set = (page: Page, at: number, text: string) =>
  field(page, 'Value', at).evaluate((element: HTMLTextAreaElement, value) => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, 'value')?.set?.call(
      element,
      value,
    );
    element.dispatchEvent(new Event('input', { bubbles: true }));
  }, text);

const int = (text: string) => `{"$grax":"int","v":"${text}"}`;
const tagged = (text: string) => `{"$grax":"f64","v":"${text}"}`;

/** Name, type, what is typed, what is in the body, and what the table then shows. */
const VALUES: [string, string, string | undefined, string, string][] = [
  ['nothing', 'null', undefined, 'null', 'null'],
  // Left as the choice comes.
  ['yes', 'boolean', undefined, 'true', 'true'],
  ['no', 'boolean', 'false', 'false', 'false'],
  ['small', 'integer', '42', '42', '42'],
  ['odd', 'integer', '9007199254740993', int('9007199254740993'), '9007199254740993'],
  ['most', 'integer', '9223372036854775807', int('9223372036854775807'), '9223372036854775807'],
  ['least', 'integer', '-9223372036854775808', int('-9223372036854775808'), '-9223372036854775808'],
  ['one', 'float', '1.0', '1.0', '1.0'],
  ['whole', 'float', '1', '1.0', '1.0'],
  ['zero', 'float', '0.0', '0.0', '0.0'],
  ['minus', 'float', '-0.0', tagged('-0'), '-0.0'],
  ['thousand', 'float', '1e3', '1e3', '1000.0'],
  ['none', 'float', 'nan', tagged('nan'), 'NaN'],
  ['high', 'float', 'inf', tagged('inf'), 'Infinity'],
  ['low', 'float', '-inf', tagged('-inf'), '-Infinity'],
];

test('each value reaches the server as typed, with its type, also from a shut panel', async ({
  page,
  app: { bodies },
}) => {
  await button(page, 'Parameters').click();
  for (const [at, [name, type, typed]] of VALUES.entries()) {
    await parameter(page, at + 1, name, type, typed);
  }
  const counted = button(page, `Parameters ${VALUES.length}`);
  await counted.click();
  await expect(field(page, 'Name', 1)).toHaveCount(0);
  // The number is in the name, and said nowhere else.
  await expect(counted).toHaveText(`Parameters ${VALUES.length}`);
  await expect(counted).toHaveAccessibleDescription('');
  await write(page, `RETURN ${VALUES.map(([name]) => `$${name} AS ${name}`).join(', ')}`);
  await button(page, 'Run').click();
  await expect(cells(page)).toHaveCount(VALUES.length);
  // The client writes the names in the order of their code points.
  const sent = [...VALUES]
    .sort(([one], [other]) => (one < other ? -1 : 1))
    .map(([name, , , body]) => `"${name}":${body}`)
    .join(',');
  expect(bodies).toHaveLength(1);
  expect(bodies[0]).toContain(`"params":{${sent}},"mode":`);
  for (const [at, [name, , , , shown]] of VALUES.entries()) {
    await expect(cells(page).nth(at), name).toHaveText(shown);
  }
});

test('a parameter at fault is said with its row, and nothing is sent or asked', async ({
  page,
  app: { bodies },
}) => {
  await write(page, 'PROFILE RETURN $a AS a');
  await button(page, 'Parameters').click();
  await parameter(page, 1, '', 'integer', '1');
  const refused = async (said: string) => {
    await button(page, 'Run').click();
    await expect(notice(page, said)).toBeVisible();
    await expect(question(page)).toHaveCount(0);
  };
  await refused('Parameter 1: it has no name.');
  await expect(field(page, 'Name', 1)).toHaveAttribute('aria-invalid', 'true');
  await expect(field(page, 'Value', 1)).toHaveAttribute('aria-invalid', 'false');
  await field(page, 'Name', 1).fill('1a');
  await refused('Parameter 1: a name is letters, digits and _, and does not begin with a digit.');
  await field(page, 'Name', 1).fill('a');
  await parameter(page, 2, 'a', 'integer', '2');
  await refused('Parameter 2: an earlier parameter has this name.');
  await field(page, 'Name', 2).fill('b');
  await field(page, 'Value', 2).fill('9223372036854775808');
  await refused(
    'Parameter 2: an integer is digits, from -9223372036854775808 to 9223372036854775807.',
  );
  await field(page, 'Type', 2).selectOption('float');
  await field(page, 'Value', 2).fill('one');
  await refused('Parameter 2: a float is a number such as 1.5 or 1e3, or nan, inf, -inf or -0.');
  await expect(field(page, 'Value', 2)).toHaveAttribute('aria-invalid', 'true');
  await expect(field(page, 'Name', 2)).toHaveAttribute('aria-invalid', 'false');
  expect(bodies).toEqual([]);
  await expect(page.getByRole('article')).toHaveCount(0);

  // The row taken away, the next press sends what is left, and the notice goes.
  await button(page, 'Remove parameter 2').click();
  await expect(button(page, 'Add parameter')).toBeFocused();
  await expect(field(page, 'Name', 2)).toHaveCount(0);
  await button(page, 'Run').click();
  await question(page).getByRole('button', { name: 'Run and measure' }).click();
  // A profile answers with a plan, and no table.
  await expect(newest(page).getByRole('heading')).toHaveText('Complete');
  await expect(page.getByText(/^Parameter \d+:/)).toHaveCount(0);
  expect(bodies).toHaveLength(1);
  expect(bodies[0]).toContain('"params":{"a":1},"mode":');
  await write(page, 'RETURN $a AS a');
  await button(page, 'Run').click();
  await expect(cells(page)).toHaveText(['1']);
});

test('the values are those of the press, not of the answer to PROFILE', async ({
  page,
  app: { bodies },
}) => {
  await write(page, 'PROFILE RETURN $a AS a');
  await button(page, 'Parameters').click();
  await parameter(page, 1, 'a', 'integer', '1');
  await button(page, 'Run').click();
  await expect(question(page)).toBeVisible();
  // The dialog is modal, so the edit behind it is made by script, as typing would tell the page.
  await page.locator('#params input.value').evaluate((input: HTMLInputElement) => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')?.set?.call(input, '2');
    input.dispatchEvent(new Event('input', { bubbles: true }));
  });
  await question(page).getByRole('button', { name: 'Run and measure' }).click();
  await expect(newest(page).getByRole('heading')).toHaveText('Complete');
  await expect(field(page, 'Value', 1)).toHaveValue('2');
  expect(bodies).toHaveLength(1);
  expect(bodies[0]).toContain('"params":{"a":1},"mode":');
  // The edit was taken, and is what the next press sends.
  await write(page, 'RETURN $a AS a');
  await button(page, 'Run').click();
  await expect(cells(page)).toHaveText(['2']);
  expect(bodies[1]).toContain('"params":{"a":2},"mode":');
});

test('a parameter is stored nowhere, and a reload forgets it', async ({
  page,
  app: { bodies },
}) => {
  const planted = '8675309867530986';
  await button(page, 'Parameters').click();
  await parameter(page, 1, 'kept_nowhere', 'integer', planted);
  await write(page, 'RETURN $kept_nowhere AS a');
  await button(page, 'Run').click();
  await expect(cells(page)).toHaveText([planted]);
  const stored = await page.evaluate(() =>
    JSON.stringify([{ ...localStorage }, { ...sessionStorage }, document.cookie, location.href]),
  );
  expect(stored).not.toContain(planted);

  await page.reload();
  await expect(page.locator('html[data-ready]')).toHaveCount(1);
  await expect(button(page, 'Parameters')).toHaveText('Parameters');
  await button(page, 'Parameters').click();
  await expect(field(page, 'Name', 1)).toHaveCount(0);
  await write(page, 'RETURN 1 AS a');
  await button(page, 'Run').click();
  await expect(cells(page)).toHaveText(['1']);
  expect(bodies.at(-1)).toContain('"params":{},"mode":');
});

test('a double click removes one row, and the focus goes to the next one', async ({
  page,
  app: _,
}) => {
  await button(page, 'Parameters').click();
  for (const [at, name] of ['a', 'b', 'c'].entries()) {
    await parameter(page, at + 1, name, 'integer', `${at + 1}`);
  }
  await button(page, 'Remove parameter 1').dblclick();
  await expect(field(page, 'Name', 3)).toHaveCount(0);
  await expect(field(page, 'Name', 1)).toHaveValue('b');
  await expect(field(page, 'Value', 1)).toHaveValue('2');
  await expect(field(page, 'Name', 2)).toHaveValue('c');
  await expect(field(page, 'Value', 2)).toHaveValue('3');
  await expect(button(page, 'Remove parameter 1')).toBeFocused();
});

test('a row added by key takes the focus and is in sight, however many there are', async ({
  page,
  app: _,
}) => {
  await button(page, 'Parameters').click();
  for (let at = 1; at <= 10; at++) {
    await button(page, 'Add parameter').focus();
    await page.keyboard.press('Enter');
    await expect(field(page, 'Name', at)).toBeFocused();
    // All but what a scroll by whole pixels may leave of one.
    await expect(field(page, 'Name', at)).toBeInViewport({ ratio: 0.95 });
  }
});

/** Name, type, what is typed, what is in the body, and what the table then shows. */
const WRITTEN: [string, string, string, string, string][] = [
  ['blank', 'string', '', '""', '""'],
  [
    'lines',
    'string',
    ' one\ntwo\n\n"3" ',
    JSON.stringify(' one\ntwo\n\n"3" '),
    JSON.stringify(' one\ntwo\n\n"3" '),
  ],
  // Set with CR and CRLF, which the field itself turns into LF.
  ['pasted', 'string', 'a\r\nb\rc', JSON.stringify('a\nb\nc'), JSON.stringify('a\nb\nc')],
  ['raw', 'bytes', 'AP8Q', '{"$grax":"bytes","v":"AP8Q"}', 'bytes AP8Q'],
  [
    'row',
    'list',
    `[1.0,\n ${int('9223372036854775807')}, "a\\r"]`,
    `[1.0,${int('9223372036854775807')},"a\\r"]`,
    '[1.0, 9223372036854775807, "a\\r"]',
  ],
  [
    'under',
    'map',
    '{"z": -1,\n "a": [null, {}]}',
    '{"a":[null,{}],"z":-1}',
    '{a: [null, {}], z: -1}',
  ],
];

test('strings, bytes, lists and maps reach the server as written, breaks as LF', async ({
  page,
  app: { bodies },
}) => {
  await button(page, 'Parameters').click();
  for (const [at, [name, type, typed]] of WRITTEN.entries()) {
    await parameter(page, at + 1, name, type, typed);
  }
  await write(page, `RETURN ${WRITTEN.map(([name]) => `$${name} AS ${name}`).join(', ')}`);
  await button(page, 'Run').click();
  await expect(cells(page)).toHaveCount(WRITTEN.length);
  const sent = [...WRITTEN]
    .sort(([one], [other]) => (one < other ? -1 : 1))
    .map(([name, , , body]) => `"${name}":${body}`)
    .join(',');
  expect(bodies).toHaveLength(1);
  expect(bodies[0]).toContain(`"params":{${sent}},"mode":`);
  for (const [at, [name, , , , shown]] of WRITTEN.entries()) {
    await expect(cells(page).nth(at), name).toHaveText(shown);
  }
});

test('line breaks stay in sight when the type is changed to one of a single line', async ({
  page,
  app: { bodies },
}) => {
  await button(page, 'Parameters').click();
  await parameter(page, 1, 'a', 'string', '1\n2');
  for (const type of ['integer', 'float', 'bytes']) {
    await field(page, 'Type', 1).selectOption(type);
    await expect(field(page, 'Value', 1)).toHaveValue('1\n2');
    await expect(field(page, 'Value', 1)).toHaveJSProperty('tagName', 'TEXTAREA');
  }
  await field(page, 'Type', 1).selectOption('integer');
  await write(page, 'RETURN $a AS a');
  await button(page, 'Run').click();
  await expect(
    notice(
      page,
      'Parameter 1: an integer is digits, from -9223372036854775808 to 9223372036854775807.',
    ),
  ).toBeVisible();
  expect(bodies).toEqual([]);
  // Typed over, it is still the same field.
  await field(page, 'Value', 1).fill('12');
  await expect(field(page, 'Value', 1)).toBeFocused();
  await expect(field(page, 'Value', 1)).toHaveJSProperty('tagName', 'TEXTAREA');
});

test('in the field of a string Enter breaks the line and sends nothing, and Tab leaves it', async ({
  page,
  app: { bodies },
}) => {
  await write(page, 'RETURN $a AS a');
  await button(page, 'Parameters').click();
  await parameter(page, 1, 'a', 'string', 'one');
  await field(page, 'Value', 1).press('Enter');
  await page.keyboard.type('two');
  await expect(field(page, 'Value', 1)).toHaveValue('one\ntwo');
  await expect(page.getByRole('article')).toHaveCount(0);
  await page.keyboard.press('Tab');
  await expect(button(page, 'Remove parameter 1')).toBeFocused();
  await page.keyboard.press('Shift+Tab');
  await expect(field(page, 'Value', 1)).toBeFocused();
  await expect(field(page, 'Value', 1)).toHaveValue('one\ntwo');
  expect(bodies).toEqual([]);
});

test('the notice of a row at fault goes when the rows change, and the field stays marked', async ({
  page,
  app: { bodies },
}) => {
  await write(page, 'RETURN $b AS b');
  await button(page, 'Parameters').click();
  await parameter(page, 1, 'a', 'integer', '1');
  await parameter(page, 2, 'b', 'integer', 'x');
  await button(page, 'Run').click();
  const said = page.getByText(/^Parameter \d+:/);
  await expect(said).toHaveText(/^Parameter 2:/);
  await button(page, 'Remove parameter 1').click();
  await expect(said).toHaveCount(0);
  await expect(field(page, 'Value', 1)).toHaveValue('x');
  await expect(field(page, 'Value', 1)).toHaveAttribute('aria-invalid', 'true');
  expect(bodies).toEqual([]);
});

/** Well formed: it is refused for being a node, and for nothing else. */
const NODE = `{"$grax":"node","v":{"db":"${'0a'.repeat(16)}","id":"1","labels":[],"props":{}}}`;
/** So many lines of 99 characters. In the body a break takes two bytes, so each takes 101. */
const long = (lines: number) => `${'x'.repeat(99)}\n`.repeat(lines);

test('a value too large, too deep or an entity is said, and nothing is sent', async ({
  page,
  app: { bodies },
}) => {
  await write(page, 'RETURN $a AS a');
  await button(page, 'Parameters').click();
  // Under 1 MiB as typed, and over it as sent.
  await parameter(page, 1, 'a', 'string');
  await set(page, 1, long(10_382));
  const refused = async (type: string, value: string | undefined, why: string) => {
    // Emptied first: a fill over the long value would take minutes.
    if (value !== undefined) await set(page, 1, '');
    await field(page, 'Type', 1).selectOption(type);
    if (value !== undefined) await field(page, 'Value', 1).fill(value);
    await button(page, 'Run').click();
    await expect(notice(page, `Parameter 1: ${why}`)).toBeVisible();
  };
  await refused('string', undefined, 'the value is over 1 MiB.');
  await refused('list', `${'['.repeat(66)}${']'.repeat(66)}`, 'the value is nested too deeply.');
  await refused('list', `[${NODE}]`, 'a node, relationship or path cannot be sent.');
  expect(bodies).toEqual([]);
  await expect(page.getByRole('article')).toHaveCount(0);
});

test('a request over 4 MiB is said, and nothing is sent', async ({ page, app: { bodies } }) => {
  await write(page, 'RETURN 1 AS a');
  await button(page, 'Parameters').click();
  // Each within the bound of a value, the five of them over that of a request.
  const large = long(9_000);
  for (let at = 1; at <= 5; at++) {
    await parameter(page, at, `p${at}`, 'string');
    await set(page, at, large);
  }
  await button(page, 'Run').click();
  await expect(
    notice(page, 'Not sent: the statement or its parameters are too large or cannot be sent.'),
  ).toBeVisible();
  expect(bodies).toEqual([]);
  await expect(page.getByRole('article')).toHaveCount(0);
  // One fewer, and it goes.
  await button(page, 'Remove parameter 5').click();
  // What was refused is no longer what would be sent.
  await expect(page.getByText(/^Not sent:/)).toHaveCount(0);
  await button(page, 'Run').click();
  await expect(cells(page)).toHaveText(['1']);
  expect(bodies).toHaveLength(1);
});
