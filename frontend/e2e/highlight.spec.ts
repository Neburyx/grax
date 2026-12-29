/** What the editor colours and marks, and what it does with the text. */
import { expect, type Page } from '@playwright/test';
import {
  clipboard,
  copied,
  editor,
  lines,
  paste,
  readable,
  STATEMENT,
  test,
} from './editor-page.ts';

const KINDS = ['keyword', 'string', 'number', 'parameter'];

test('each kind of token has its class and its colour, and a comment is one of them', async ({
  page,
  app: _,
}) => {
  await editor(page).click();
  await paste(page, `${STATEMENT}\n'\u202e'`);
  const pieces = (kind: string) => page.locator(`.cm-content .tok-${kind}`);
  const words = ['match', 'WHERE', 'AND', 'TRUE', 'RETURN', 'LIMIT'];
  await expect(pieces('keyword')).toHaveText(words);
  await expect(pieces('string')).toHaveText(["'Ada'", "'\\u202E'"]);
  await expect(pieces('number')).toHaveText(['1.5e3', '25']);
  await expect(pieces('comment')).toHaveText(['// "not" a comment, 7']);
  await expect(pieces('parameter')).toHaveText(['$min']);
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [
      ...KINDS.map((kind): [string, string] => [`.cm-content .tok-${kind}`, `--tok-${kind}`]),
      ['.cm-content .tok-comment', '--text-2'],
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
  // As a keyboard sends it: with `z`, the editor takes this for undo, except on macOS.
  await page.keyboard.press('ControlOrMeta+Shift+Z');
  expect(await copied(page)).toBe(`${typed}MATCH (n)`);
  // A key held down repeats, and each repeat breaks the line.
  await page.keyboard.press('ControlOrMeta+End');
  await page.keyboard.down('Enter');
  await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  expect(await copied(page)).toBe(`${typed}MATCH (n)\n\n`);
});

/** Where these characters of the first line are drawn: the left edge and the right. */
const span = (page: Page, from: number, to: number) =>
  page
    .locator('.cm-line')
    .first()
    .evaluate(
      (line, [start = 0, end = 0]) => {
        const walker = document.createTreeWalker(line, NodeFilter.SHOW_TEXT);
        const range = document.createRange();
        for (let before = 0; walker.nextNode(); ) {
          const { length } = walker.currentNode as Text;
          if (start >= before && start < before + length)
            range.setStart(walker.currentNode, start - before);
          if (end > before && end <= before + length)
            range.setEnd(walker.currentNode, end - before);
          before += length;
        }
        const { left, right } = range.getBoundingClientRect();
        return { left, right };
      },
      [from, to],
    );

/** Where the cursor is drawn: in the frame after the one that moved it. */
async function cursorAt(page: Page) {
  await page.evaluate(
    () => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done))),
  );
  return (await page.locator('.cm-cursor-primary').boundingBox())?.x ?? -1;
}

/** Where the text goes that is typed now, which is then taken out again. */
async function typedAt(page: Page) {
  await page.keyboard.type('#');
  const at = (await lines(page)).indexOf('#');
  await page.keyboard.press('ControlOrMeta+z');
  return at;
}

test('a string that reads from the right is drawn and moved through by itself', async ({
  page,
  app: _,
}) => {
  const text = "RETURN '\u05d0\u05d1\u05d2 \u05d3\u05d4\u05d5', '\u05d6\u05d7 12' AS x";
  await editor(page).click();
  await paste(page, text);
  // What is written between the two strings, and after them, stays there.
  const [one, two] = [await span(page, 7, 16), await span(page, 18, 25)];
  const comma = await span(page, 16, 17);
  expect(one.right).toBeLessThanOrEqual(comma.left + 0.5);
  expect(comma.right).toBeLessThanOrEqual(two.left + 0.5);
  await page.keyboard.press('Home');
  const places: number[] = [];
  let last = -1;
  for (let press = 0; press <= text.length; press++) {
    const x = await cursorAt(page);
    expect(x, `press ${press}`).toBeGreaterThan(last);
    last = x;
    places.push(await typedAt(page));
    await page.keyboard.press('ArrowRight');
  }
  expect(new Set(places).size).toBe(text.length + 1);
  // A click beside a letter puts the cursor beside it: before \u05d4 is on its right.
  const letter = await span(page, 12, 13);
  const box = await page.locator('.cm-line').first().boundingBox();
  const middle = (box?.y ?? 0) + (box?.height ?? 0) / 2;
  await page.mouse.click(letter.right - 1, middle);
  expect(await typedAt(page)).toBe(12);
  // Two presses to the right go back over two letters, which are what is selected and marked.
  await page.keyboard.press('Shift+ArrowRight');
  await page.keyboard.press('Shift+ArrowRight');
  expect(await clipboard(page, 'copy')).toBe(text.slice(10, 12));
  const letters = await span(page, 10, 12);
  const marked = () => page.locator('.cm-selectionBackground').first().boundingBox();
  // Both edges at once: the box is drawn a frame after the press, and after the first press alone
  // it already begins where it will.
  const off = async () => {
    const box = await marked();
    if (!box) return Number.POSITIVE_INFINITY;
    return Math.max(Math.abs(box.x - letters.left), Math.abs(box.x + box.width - letters.right));
  };
  await expect.poll(off).toBeLessThan(2);
});

test('a string that began above the view is still a string', async ({ page, app: _ }) => {
  await editor(page).click();
  await paste(page, `'${'\nMATCH 1'.repeat(200)}`);
  // The editor's own: the empty page colours the statements it offers.
  const keywords = page.locator('.cm-content .tok-keyword');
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
  const coloured = page.locator('.cm-content .tok-keyword').first();
  const at = `${'RETURN 1\n'.repeat(11_111)}x`;
  expect(at).toHaveLength(100_000);
  const off = async () => {
    await expect(notice).toHaveText(
      'Highlighting and completion are off above 100,000 characters.',
    );
    await readable(page, [['#long', '--text']]);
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

// A control before the first letter that reads from the right once cut the string's direction in two:
// its end, the closing quote too, was drawn from the right.
for (const before of ['', 'a']) {
  const name = before ? 'after a letter' : 'at its start';
  test(`a string with U+202E ${name} is drawn and moved through in order`, async ({
    page,
    app: _,
  }) => {
    const text = `'${before}\u202e\u05d0gpj.exe'`;
    /** As it is drawn: the control is its escape, in one step of the cursor. */
    const drawn = [...text].map((each) => (each === '\u202e' ? '\\u202E' : each));
    const starts = drawn.map((_, at) => drawn.slice(0, at).join('').length);
    await editor(page).click();
    await paste(page, text);
    await expect(page.locator('.cm-specialChar')).toHaveText('\\u202E');
    let edge = -1;
    for (const [at, each] of drawn.entries()) {
      const { left } = await span(page, starts[at] ?? 0, (starts[at] ?? 0) + each.length);
      expect(left, `character ${at}`).toBeGreaterThan(edge);
      edge = left;
    }
    const places = [...starts, drawn.join('').length];
    await page.keyboard.press('Home');
    const xs: number[] = [];
    for (const place of places) {
      xs.push(await cursorAt(page));
      expect(await typedAt(page)).toBe(place);
      await page.keyboard.press('ArrowRight');
    }
    expect(xs).toEqual([...new Set(xs)].sort((a, b) => a - b));
    await page.keyboard.press('End');
    for (const x of xs.toReversed()) {
      expect(await cursorAt(page)).toBeCloseTo(x, 0);
      await page.keyboard.press('ArrowLeft');
    }
  });
}
