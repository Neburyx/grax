/** What the editor colours and marks, and what it does with the text. */
import { expect } from '@playwright/test';
import { copied, editor, paste, readable, STATEMENT, test } from './editor-page.ts';

const KINDS = ['keyword', 'string', 'number', 'parameter'];

test('each kind of token has its class and its colour, and there are no comments', async ({
  page,
  app: _,
}) => {
  await editor(page).click();
  await paste(page, `${STATEMENT}\n'\u202e'`);
  const pieces = (kind: string) => page.locator(`.tok-${kind}`);
  const words = ['match', 'WHERE', 'AND', 'TRUE', 'RETURN', 'LIMIT'];
  await expect(pieces('keyword')).toHaveText(words);
  await expect(pieces('string')).toHaveText(["'Ada'", '"not"', "'", "'"]);
  await expect(pieces('number')).toHaveText(['1.5e3', '25', '7']);
  await expect(pieces('parameter')).toHaveText(['$min']);
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [
      ...KINDS.map((kind): [string, string] => [`.tok-${kind}`, `--tok-${kind}`]),
      ['.cm-specialChar', '--tok-mark'],
    ]);
  }
});

test('controls and line ends are shown, and the text keeps them', async ({ page, app: _ }) => {
  await editor(page).click();
  // Each control that the library's own list lacks, and one that it has.
  const controls = 'a\u202a\u202b\u202c\u2068\u202e\u2028\tb';
  await paste(page, `${controls}\r\nc\rd`);
  await expect(page.locator('.cm-specialChar')).toHaveText(
    ['202A', '202B', '202C', '2068', '202E', '2028'].map((code) => `\\u${code}`),
  );
  expect(await copied(page)).toBe(`${controls}\nc\nd`);
});

test('Enter only breaks the line, and undo and redo work', async ({ page, app: _ }) => {
  await editor(page).click();
  // Indented, and with spaces before the cursor inside a string: an indenting Enter would change both.
  await page.keyboard.type("  RETURN 'a   ");
  await page.keyboard.press('Enter');
  await page.keyboard.type("b'");
  await page.keyboard.press('Shift+Enter');
  const typed = "  RETURN 'a   \nb'\n";
  expect(await copied(page)).toBe(typed);
  await page.keyboard.press('ControlOrMeta+End');
  await paste(page, 'MATCH (n)');
  await page.keyboard.press('ControlOrMeta+z');
  expect(await copied(page)).toBe(typed);
  await page.keyboard.press('ControlOrMeta+Shift+z');
  expect(await copied(page)).toBe(`${typed}MATCH (n)`);
  // A key held down repeats, and each repeat breaks the line.
  await page.keyboard.press('ControlOrMeta+End');
  await page.keyboard.down('Enter');
  await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  expect(await copied(page)).toBe(`${typed}MATCH (n)\n\n`);
});

test('a string that began above the view is still a string', async ({ page, app: _ }) => {
  await editor(page).click();
  await paste(page, `'${'\nMATCH 1'.repeat(200)}`);
  const keywords = page.locator('.tok-keyword');
  await expect(page.locator('.tok-string').first()).toBeVisible();
  await expect(keywords).toHaveCount(0);
  await page.keyboard.press('ControlOrMeta+Home');
  await page.keyboard.press('Delete');
  await page.keyboard.press('ControlOrMeta+End');
  await expect(keywords.last()).toBeVisible();
  await page.keyboard.press('ControlOrMeta+Home');
  await page.keyboard.type("'");
  await page.keyboard.press('ControlOrMeta+End');
  await expect(keywords).toHaveCount(0);
});

test('above 100,000 characters nothing is coloured, and the page says so', async ({
  page,
  app: _,
}) => {
  const notice = page.locator('#long');
  const coloured = page.locator('.tok-keyword').first();
  const at = `${'RETURN 1\n'.repeat(11_111)}x`;
  expect(at).toHaveLength(100_000);
  const off = async () => {
    await expect(notice).toHaveText('Highlighting is off above 100,000 characters.');
    await readable(page, [['#long', '--text-2']]);
    await expect(coloured).toHaveCount(0);
  };
  const on = async () => {
    await expect(coloured).toBeVisible();
    await expect(notice).toHaveText('');
  };
  await editor(page).click();
  await paste(page, at);
  await on();
  await page.keyboard.type('y');
  await off();
  await page.keyboard.press('Backspace');
  await on();
  expect(await copied(page)).toBe(at);
  await paste(page, `${at}y`);
  await off();
  // Edited while over, and not cut.
  await page.keyboard.type('z');
  await off();
  expect(await copied(page)).toBe(`${at}yz`);
});

test('typing over a selection that starts in a coloured word asks for no style', async ({
  page,
  app: _,
}) => {
  const keyboard = await page.context().newCDPSession(page);
  const compose = (text: string) =>
    keyboard.send('Input.imeSetComposition', {
      text,
      selectionStart: text.length,
      selectionEnd: text.length,
    });
  await editor(page).click();
  await page.keyboard.type('RETURN 1');
  await page.keyboard.press('ControlOrMeta+a');
  await page.keyboard.type('x');
  expect(await copied(page)).toBe('x');
  await page.keyboard.press('ControlOrMeta+z');
  expect(await copied(page)).toBe('RETURN 1');
  // The same through an input method, which cannot be stopped before it writes.
  await compose('k');
  await compose('ka');
  await keyboard.send('Input.insertText', { text: 'KA' });
  expect(await copied(page)).toBe('KA');
  // One undo gives back what was selected, and takes nothing typed before it.
  await page.keyboard.press('ControlOrMeta+z');
  expect(await copied(page)).toBe('RETURN 1');
  // The case ends, as every one does, with no policy violation.
});
