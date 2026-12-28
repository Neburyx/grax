/** The editor and the screen under the content policy, by computed styles and by use. */
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { expect, type Page } from '@playwright/test';
import { APP, HARNESS, OUTPUT } from '../scripts/outputs.ts';
import {
  contrast,
  EMPTY,
  editor,
  lines,
  NUMBERS,
  painted,
  paste,
  readable,
  STATEMENT,
  style,
  test,
  token,
} from './editor-page.ts';
import { POLICY } from './served.ts';
import { staticServer } from './static-server.ts';

test('the editor is styled by adopted sheets alone', async ({ page, app: _ }) => {
  const found = await editor(page).evaluate((element) => {
    const root = element.getRootNode() as ShadowRoot;
    return {
      shadow: root instanceof ShadowRoot,
      adopted: root.adoptedStyleSheets.length > 0,
      elements: root.querySelectorAll('style').length + document.querySelectorAll('style').length,
    };
  });
  expect(found).toEqual({ shadow: true, adopted: true, elements: 0 });
  expect(await style(page, '.cm-scroller', 'display')).toBe('flex');
  expect(await style(page, '.cm-scroller', 'line-height')).toBe('20px');
  expect(await style(page, '.cm-scroller', 'font-family')).toContain('ui-monospace');
  expect(await style(page, '.cm-content', 'white-space')).toBe('pre');
});

test('the screen can be read, in the tokens of the system’s scheme', async ({ page, app: _ }) => {
  const grounds: string[] = [];
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [
      ...EMPTY,
      ['.empty h1', '--text'],
      ['.empty p', '--text-2'],
      ['.brand', '--text'],
    ]);
    const ground = await style(page, '.cm-editor', 'background-color');
    expect(ground).toBe(await token(page, '--surface'));
    grounds.push(ground);
  }
  expect(grounds[0]).not.toBe(grounds[1]);

  // Focused, the editor is another in the library's eyes: empty, and then with a statement.
  await editor(page).click();
  await expect(page.locator('.cm-editor.cm-focused')).toBeVisible();
  for (const [typed, texts] of [
    ['', EMPTY],
    ['RETURN 1', [NUMBERS, ['.cm-line', '--text']]],
  ] as const) {
    await page.keyboard.type(typed);
    for (const colorScheme of ['light', 'dark'] as const) {
      await page.emulateMedia({ colorScheme });
      await readable(page, [...texts] as [string, string][]);
      // The cursor blinks by its opacity, which is left alone: it is shown, and has a line.
      await expect(page.locator('.cm-cursor')).toBeVisible();
      const width = await style(page, '.cm-cursor', 'border-left-width');
      expect(Number.parseFloat(width)).toBeGreaterThan(0);
      expect(await style(page, '.cm-cursor', 'border-left-style')).toBe('solid');
      const [cursor, behind] = await painted(page, '.cm-cursor', 'border-left-color');
      expect(contrast(cursor, behind)).toBeGreaterThanOrEqual(3);
    }
  }
});

test('the editor takes text and gives it back', async ({ page, app: _ }) => {
  await expect(page.locator('.cm-placeholder')).toHaveText('Write a statement');
  await editor(page).click();
  await page.keyboard.type('MATCH (n)');
  await page.keyboard.press('Enter');
  await page.keyboard.type('RETURN nn');
  await page.keyboard.press('Backspace');
  expect(await lines(page)).toBe('MATCH (n)\nRETURN n');
  await expect(page.locator('.cm-placeholder')).toHaveCount(0);

  await page.keyboard.press('ControlOrMeta+a');
  const selection = () => style(page, '.cm-selectionBackground', 'background-color');
  const drawn: string[] = [];
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    const colour = await selection();
    // Strong enough to be seen, weak enough to be read through, over the text it covers.
    const strength = Number(/\/ ([\d.]+)\)$/.exec(colour)?.[1]);
    expect(strength).toBeGreaterThanOrEqual(0.2);
    expect(strength).toBeLessThanOrEqual(0.5);
    const rectangle = page.locator('.cm-selectionBackground').first();
    await expect(rectangle).toBeVisible();
    expect((await rectangle.boundingBox())?.width).toBeGreaterThan(20);
    drawn.push(colour);
  }
  expect(drawn[0]).not.toBe(drawn[1]);
  await page.keyboard.type('RETURN 1');
  expect(await lines(page)).toBe('RETURN 1');
});

test('the editor shows its focus and gives it up by Tab', async ({ page, app: _ }) => {
  const ring = () => style(page, '.cm-editor', 'outline-style');
  expect(await ring()).toBe('none');
  // The rail comes first: its three drawers and Admin, then the theme's button.
  for (const name of ['Schema', 'Saved', 'History', 'Admin']) {
    await page.keyboard.press('Tab');
    await expect(page.getByRole('button', { name, exact: true })).toBeFocused();
  }
  await page.keyboard.press('Tab');
  await expect(page.getByRole('button', { name: /^Use (dark|light) theme$/ })).toBeFocused();
  await page.keyboard.press('Tab');
  await expect(editor(page)).toBeFocused();
  // The library marks its focus a moment after the browser gives it.
  await expect.poll(ring).toBe('solid');
  for (const colorScheme of ['dark', 'light'] as const) {
    await page.emulateMedia({ colorScheme });
    expect(await ring()).toBe('solid');
    expect(await style(page, '.cm-editor', 'outline-width')).toBe('2px');
    const [colour, behind, seen] = await painted(page, '.cm-editor', 'outline-color');
    expect(seen).toBe(1);
    expect(colour).toBe(await token(page, '--focus'));
    // Against the editor inside it and the page around it.
    expect(contrast(colour, behind)).toBeGreaterThanOrEqual(3);
    expect(contrast(colour, await token(page, '--ground'))).toBeGreaterThanOrEqual(3);
  }
  // Nothing inside is painted over the ring: all of it starts and ends within.
  const inset = await page.locator('.cm-editor').evaluate((frame) => {
    const outer = frame.getBoundingClientRect();
    return [...frame.children].flatMap((child) => {
      const box = child.getBoundingClientRect();
      if (box.width === 0) return [];
      const sides = [box.left - outer.left, box.top - outer.top];
      return [...sides, outer.right - box.right, outer.bottom - box.bottom];
    });
  });
  expect(inset.length).toBeGreaterThan(0);
  expect(Math.min(...inset)).toBeGreaterThanOrEqual(2);
  await page.keyboard.press('Tab');
  await expect(editor(page)).not.toBeFocused();
  await expect.poll(ring).toBe('none');
  await editor(page).click();
  await expect.poll(ring).toBe('solid');
});

test('the editor grows to eight lines and then scrolls', async ({ page, app: _ }) => {
  const scroller = page.locator('.cm-scroller');
  const size = () =>
    scroller.evaluate((element) => ({
      height: element.clientHeight,
      down: element.scrollTop > 0,
      sideways: element.scrollLeft > 0,
      page: document.documentElement.scrollWidth <= window.innerWidth,
    }));
  /** The cursor is within what the editor shows: where the typing has got to can be seen. */
  const inView = () =>
    scroller.evaluate((element) => {
      const shown = element.getBoundingClientRect();
      const cursor = element.querySelector('.cm-cursor')?.getBoundingClientRect();
      if (!cursor) return false;
      const across = cursor.left >= shown.left && cursor.left <= shown.right;
      return across && cursor.top >= shown.top - 1 && cursor.bottom <= shown.bottom + 1;
    });
  await expect.poll(size).toEqual({ height: 80, down: false, sideways: false, page: true });
  await editor(page).click();
  for (let line = 1; line < 8; line++) await page.keyboard.press('Enter');
  await expect.poll(size).toEqual({ height: 180, down: false, sideways: false, page: true });
  await page.keyboard.press('Enter');
  await page.keyboard.insertText('x'.repeat(400));
  await expect.poll(size).toEqual({ height: 180, down: true, sideways: true, page: true });
  await expect.poll(inView).toBe(true);
  // The reader can scroll too: by the wheel, which an element that only clips does not follow.
  await scroller.hover();
  await page.mouse.wheel(-10_000, 0);
  await page.mouse.wheel(0, -10_000);
  await expect.poll(size).toMatchObject({ down: false, sideways: false });
  await page.mouse.wheel(10_000, 0);
  await page.mouse.wheel(0, 10_000);
  await expect.poll(inView).toBe(true);
});

test('an editor that cannot start says so, and the page is not ready', async ({ page }) => {
  const server = await staticServer(APP);
  try {
    await page.addInitScript(() => {
      Element.prototype.attachShadow = () => {
        throw new Error('<b>secret</b>');
      };
    });
    await page.goto(server.origin);
    await expect(page.locator('#root')).toHaveText(
      'The page stopped working. If a statement was running, check the data before you run it again. Reload the page.',
    );
    await readable(page, [['[role="alert"]', '--text']]);
    await expect(page.locator('html[data-ready]')).toHaveCount(0);
    expect(server.violations).toEqual([]);
  } finally {
    await server.close();
  }
});

test('a style attribute is refused', async ({ page }) => {
  const server = await staticServer(APP);
  try {
    // In the document, and inside the editor's shadow root. Each on a document of its own: the
    // browser reports the same violation of one document once.
    for (const selector of ['main', '.cm-content']) {
      server.violations.length = 0;
      const answer = await page.goto(server.origin);
      expect(answer?.headers()['content-security-policy']).toBe(POLICY);
      const colour = () => style(page, selector, 'color');
      const before = await colour();
      await page
        .locator(selector)
        .evaluate((element) => element.setAttribute('style', 'color:rgb(255, 0, 0)'));
      await expect.poll(() => server.violations.join()).toContain('style-src-attr');
      expect(await colour()).toBe(before);
    }
  } finally {
    await server.close();
  }
});

test('the same editor mounted outside a shadow root is refused its styles', async ({ page }) => {
  const server = await staticServer(HARNESS);
  try {
    const answer = await page.goto(`${server.origin}/plain.html`);
    expect(answer?.headers()['content-security-policy']).toBe(POLICY);
    await expect(page.locator('.cm-content')).toContainText('RETURN 1');
    await expect.poll(() => server.violations.join()).toContain('style-src-elem');
    expect(await style(page, '.cm-scroller', 'display')).not.toBe('flex');
  } finally {
    await server.close();
  }
});

test('the screen is pictured in both themes, wide and narrow', async ({ page, app: _ }) => {
  const folder = join(OUTPUT, 'screenshots');
  mkdirSync(folder, { recursive: true });
  const picture = async (name: string) => {
    for (const scheme of ['light', 'dark'] as const) {
      await page.emulateMedia({ colorScheme: scheme });
      for (const width of [1440, 800]) {
        await page.setViewportSize({ width, height: 900 });
        await page.screenshot({ path: join(folder, `app-${scheme}-${width}-${name}.png`) });
      }
    }
  };
  await picture('empty');
  await editor(page).click();
  await paste(page, `${STATEMENT}, 'a\u202eb'`);
  await picture('typed');
  await page.keyboard.press('ControlOrMeta+a');
  await picture('selected');
  await paste(page, `${STATEMENT}\n`.repeat(900));
  await expect(page.locator('#long')).not.toHaveText('');
  await picture('long');
});

const themes = (page: Page) =>
  page.getByRole('navigation').getByRole('button', { name: /^Use (dark|light) theme$/ });
const THEME = '.rail button[aria-label^="Use "]';
const ground = (page: Page) => style(page, 'body', 'background-color');
const IN_BOTH: [string, string][] = [
  ['.rail button', '--text-2'],
  ['.tok-keyword', '--tok-keyword'],
  ['.tok-string', '--tok-string'],
  ...EMPTY.slice(0, 1),
];

test('the theme follows the system until one is chosen for the tab', async ({ page, app }) => {
  await page.emulateMedia({ colorScheme: 'light' });
  const light = await ground(page);
  await expect(themes(page)).toHaveAccessibleName('Use dark theme');
  await page.emulateMedia({ colorScheme: 'dark' });
  const dark = await ground(page);
  expect(dark).not.toBe(light);
  await expect(themes(page)).toHaveAccessibleName('Use light theme');
  await page.emulateMedia({ colorScheme: 'light' });
  await editor(page).click();
  await paste(page, "RETURN 'a'");

  // By both keys, with its ring, which can be seen in both.
  await themes(page).focus();
  for (const [key, drawn, scheme] of [
    ['Enter', dark, 'light'],
    ['Space', light, 'dark'],
    ['Enter', dark, 'light'],
  ] as const) {
    // The system's scheme says the opposite of what is chosen.
    await page.emulateMedia({ colorScheme: scheme });
    await page.keyboard.press(key);
    expect(await ground(page)).toBe(drawn);
    await readable(page, IN_BOTH);
    // Its picture and its word are both inside it, and so inside its ring.
    expect(await themes(page).evaluate((button) => button.scrollHeight - button.clientHeight)).toBe(
      0,
    );
    expect(await style(page, THEME, 'outline-style')).toBe('solid');
    const [ring, behind] = await painted(page, THEME, 'outline-color');
    expect(contrast(ring, behind)).toBeGreaterThanOrEqual(3);
    const folder = join(OUTPUT, 'screenshots');
    mkdirSync(folder, { recursive: true });
    const chosen = scheme === 'light' ? 'dark' : 'light';
    for (const width of [1440, 800]) {
      await page.setViewportSize({ width, height: 900 });
      await page.screenshot({ path: join(folder, `theme-${chosen}-${width}.png`) });
    }
  }

  // Held, the key repeats, and the theme changes once.
  for (let again = 0; again < 4; again++) {
    await page.keyboard.down('Enter');
    expect(await ground(page)).toBe(light);
  }
  await page.keyboard.up('Enter');
  await page.keyboard.press('Enter');

  await page.reload();
  await expect(page.locator('html[data-ready]')).toBeAttached();
  expect(await ground(page)).toBe(dark);
  await expect(themes(page)).toHaveAccessibleName('Use light theme');
  // A tab of its own has made no choice.
  const other = await page.context().newPage();
  await other.emulateMedia({ colorScheme: 'light' });
  await other.goto(app.origin);
  await expect(themes(other)).toHaveAccessibleName('Use dark theme');
  expect(await ground(other)).toBe(light);
  await other.close();
});

test('the theme can be chosen where the browser keeps nothing', async ({ page, app: _ }) => {
  await page.addInitScript(() => {
    Object.defineProperty(window, 'sessionStorage', {
      get() {
        throw new DOMException('refused', 'SecurityError');
      },
    });
  });
  await page.emulateMedia({ colorScheme: 'light' });
  await page.reload();
  await expect(page.locator('html[data-ready]')).toBeAttached();
  const light = await ground(page);
  await themes(page).click();
  await expect(themes(page)).toHaveAccessibleName('Use light theme');
  expect(await ground(page)).not.toBe(light);
  await themes(page).click();
  expect(await ground(page)).toBe(light);
});
