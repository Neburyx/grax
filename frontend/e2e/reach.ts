/** The hostile texts, and what of the page could make one more than text. */
import type { Page } from '@playwright/test';

/** Markup, a script, an address that runs one, one that loads, and a mark that reorders. */
export const CORPUS = [
  '<img src=x onerror="window.pwned=1">',
  '<script>window.pwned=1</script>',
  'javascript:window.pwned=1',
  'url(https://example.invalid/a.png)',
  '\u202e\u05d0gpj.exe',
];
export const ALL = CORPUS.join(' ');
/** As the page draws it. */
export const shown = (text: string) => text.replaceAll('\u202e', '\\u202E');

/**
 * What in the page, its shadow roots too, could load, run or lead somewhere, and whether anything
 * has run. A style set by script is an attribute as well: only one that loads is counted. The
 * editor sets pictures with no source beside what it draws in place of a character.
 */
export const reach = (page: Page) =>
  page.evaluate(() => {
    const found: string[] = [];
    const walk = (root: Document | ShadowRoot) => {
      for (const element of root.querySelectorAll('*')) {
        if (element.shadowRoot) walk(element.shadowRoot);
        if (element.matches('img.cm-widgetBuffer:not([src])')) continue;
        const tag = element.localName;
        if (/^(a|img|image|script|link|style|iframe|object|embed|form|base|meta)$/.test(tag)) {
          found.push(tag);
        }
        for (const { name, value } of element.attributes) {
          const runs = /^on|^(href|src|srcset|action|formaction|xlink:href)$/.test(name);
          if (runs || (name === 'style' && value.includes('url('))) found.push(`${tag} ${name}`);
        }
      }
    };
    walk(document);
    return { found: found.sort(), ran: 'pwned' in window };
  });
