/** The application under its content policy, and what the editor's tests read it with. */
import { test as base, expect, type Page } from '@playwright/test';
import { open, watch } from '../scripts/browser.ts';
import { loadProblems } from '../scripts/load.ts';
import { APP } from '../scripts/outputs.ts';
import { POLICY } from './served.ts';
import { staticServer } from './static-server.ts';

type Server = Awaited<ReturnType<typeof staticServer>>;

/** The application, loaded; every case ends with no violation and no error. */
export const test = base.extend<{ app: Server }>({
  app: async ({ page }, use) => {
    const server = await staticServer(APP);
    try {
      const { load, settled } = await watch(page.context(), server.origin);
      // The read of the schema and the worker's file, which the page asks for as it loads: a case
      // that loads the page again would break either off.
      const asked = (path: RegExp) =>
        page.context().waitForEvent('response', (response) => path.test(response.url()));
      const [answer, ...late] = await Promise.all([
        open(page, server.origin, load.errors),
        asked(/\/schema$/),
        asked(/\/assets\/worker-[^/]*$/),
      ]);
      expect(answer?.headers()['content-security-policy']).toBe(POLICY);
      await Promise.all(late.map((response) => response.finished()));
      await use(server);
      // Nothing was asked for beyond the page's own files, at the load or in use.
      expect(loadProblems(server, await settled())).toEqual([]);
    } finally {
      await server.close();
    }
  },
});

export const editor = (page: Page) => page.getByRole('textbox', { name: 'Statement' });
export const lines = async (page: Page) =>
  (await page.locator('.cm-line').allTextContents()).join('\n');
export const style = (page: Page, selector: string, property: string) =>
  page
    .locator(selector)
    .first()
    .evaluate((element, name) => getComputedStyle(element).getPropertyValue(name), property);

/** A clipboard event of its own on the content, as the browser would send one. */
export const clipboard = (page: Page, type: 'copy' | 'paste', text = '') =>
  page.locator('.cm-content').evaluate(
    (content, [kind, given]) => {
      const data = new DataTransfer();
      if (given) data.setData('text/plain', given);
      const event = new ClipboardEvent(kind, { clipboardData: data, bubbles: true });
      content.dispatchEvent(event);
      return data.getData('text/plain');
    },
    [type, text] as const,
  );
export const paste = (page: Page, text: string) => clipboard(page, 'paste', text);
/** The whole text, as the editor itself gives it. */
export async function copied(page: Page) {
  await page.keyboard.press('ControlOrMeta+a');
  return clipboard(page, 'copy');
}

/** A token of the page as a computed colour reads: the browser resolves it, however it is spelled. */
export const token = (page: Page, name: string) =>
  page.evaluate((variable) => {
    const probe = document.body.appendChild(document.createElement('i'));
    probe.style.color = `var(${variable})`;
    const { color } = getComputedStyle(probe);
    probe.remove();
    return color;
  }, name);

/** The contrast of two computed colours, 1 to 21; one that lets anything through has none. */
export function contrast(one: string, other: string) {
  const light = (colour: string) => {
    expect(colour, 'an opaque colour').toMatch(/^rgb\(/);
    const [r = 0, g = 0, b = 0] = (colour.match(/[\d.]+/g) ?? []).map((part) => {
      const value = Number(part) / 255;
      return value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4;
    });
    return 0.2126 * r + 0.7152 * g + 0.0722 * b;
  };
  const [low = 0, high = 0] = [light(one), light(other)].sort((a, b) => a - b);
  return (high + 0.05) / (low + 0.05);
}

/** A colour of the first match, and what is painted behind it, out of the shadow root too. */
export const painted = (page: Page, selector: string, property = 'color') =>
  page
    .locator(selector)
    .last()
    .evaluate((element, name) => {
      let at: Element | null = element;
      let behind = 'rgba(0, 0, 0, 0)';
      while (at && behind === 'rgba(0, 0, 0, 0)') {
        behind = getComputedStyle(at).backgroundColor;
        at = at.parentElement ?? (at.getRootNode() as ShadowRoot).host ?? null;
      }
      // A colour says nothing of what is faded, hidden or filled with another.
      const own = getComputedStyle(element);
      let seen = own.visibility === 'visible' && own.webkitTextFillColor === own.color ? 1 : 0;
      for (let in_: Element | null = element; in_; ) {
        seen *= Number(getComputedStyle(in_).opacity);
        in_ = in_.parentElement ?? (in_.getRootNode() as ShadowRoot).host ?? null;
      }
      return [own.getPropertyValue(name), behind, seen] as const;
    }, property);

/** Each of these texts is in its token, shown in full, and can be read on what is behind it. */
export async function readable(page: Page, texts: [selector: string, token: string][]) {
  for (const [selector, name] of texts) {
    await expect(page.locator(selector).last(), selector).toBeVisible();
    const [colour, behind, seen] = await painted(page, selector);
    expect(colour, selector).toBe(await token(page, name));
    expect(seen, selector).toBe(1);
    expect(contrast(colour, behind), selector).toBeGreaterThanOrEqual(4.5);
  }
}

export const NUMBERS: [string, string] = ['.cm-lineNumbers .cm-gutterElement', '--text-2'];
export const EMPTY: [string, string][] = [NUMBERS, ['.cm-placeholder', '--text-2']];

/** Every kind of token, a comment with what would else be tokens in it, and a second line. */
export const STATEMENT = [
  "match (p:Person {name: 'Ada'}) WHERE p.age > $min AND p.ok = TRUE",
  'RETURN p.name, 1.5e3 LIMIT 25 // "not" a comment, 7',
].join('\n');
