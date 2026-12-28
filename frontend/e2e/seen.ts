/** What a keyboard case asks of each stop of Tab, and what axe says of a state. */
import AxeBuilder from '@axe-core/playwright';
import { expect, type Page } from '@playwright/test';
import { contrast, token } from './editor-page.ts';

export const SCHEMES = ['light', 'dark'] as const;

/**
 * Nothing on the page, or in the part of it that is given, has an accessibility fault of WCAG's
 * levels A and AA, in either theme. A part is given where it covers the rest, whose colours cannot
 * then be judged.
 */
export async function checked(
  page: Page,
  state: string,
  part?: Parameters<AxeBuilder['include']>[0],
  /** Rules that do not hold for the part, for the reason that the case gives. */
  except: string[] = [],
) {
  for (const colorScheme of SCHEMES) {
    await page.emulateMedia({ colorScheme });
    const axe = new AxeBuilder({ page });
    if (part) axe.include(part);
    const { violations, incomplete } = await axe
      // A second page to finish in, and the fetching of style sheets, are both refused here.
      .setLegacyMode(true)
      .options({ preload: false })
      .withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa'])
      // After the options, which it adds to.
      .disableRules(except)
      .analyze();
    const found = violations.map(({ id, nodes }) => [id, nodes.map(({ target }) => target)]);
    expect(found, `${state}, ${colorScheme}`).toEqual([]);
    // Only a contrast is left undecided, and only for one of these reasons.
    const left = incomplete.flatMap(({ id, nodes }) =>
      nodes.flatMap(({ any, target }) => {
        const said = `${id}: ${any.map(({ data }) => data?.messageKey).join()}`;
        // The hint of the key that runs, a sign that is not judged and is not part of the name.
        const hint = said === 'color-contrast: nonBmp' && target.join(' ') === '.key';
        return UNSURE.has(said) || hint ? [] : [{ said, at: target.join(' ') }];
      }),
    );
    // A card's statement of one line lies under the button that opens it, which shows nothing.
    const unsure = await page.evaluate(
      (all) =>
        all
          .filter(
            ({ said, at }) =>
              said !== 'color-contrast: bgOverlap' ||
              !document.querySelector(at)?.closest('.head pre')?.querySelector('.whole'),
          )
          .map(({ said, at }) => `${said} at ${at}`),
      left,
    );
    expect(unsure, `${state}, ${colorScheme}: left undecided`).toEqual([]);
  }
}

/**
 * What axe may leave undecided here. Its colours are those of texts that `readable` and the token
 * tests hold.
 */
const UNSURE = new Set([
  // Text that a box which scrolls, or draws one line, cuts off in part.
  'color-contrast: elmPartiallyObscured',
  // The same, told of the box behind the text: the cut one lies over part of it.
  'color-contrast: elmPartiallyObscuring',
  // One character, as the number in a cell.
  'color-contrast: shortTextContent',
]);

/**
 * Marks what has the focus, through the editor's shadow root, and says how its ring is drawn: on
 * the editor's frame for its text, and against what is behind the ring, which is outside the
 * control unless the ring is drawn inwards.
 */
export const focused = (page: Page) =>
  page.evaluate(() => {
    let at = document.activeElement as HTMLElement | null;
    while (at?.shadowRoot?.activeElement) at = at.shadowRoot.activeElement as HTMLElement;
    // Kept by itself: a query of the document does not find one in a shadow root.
    const marked = window as { marked?: Element };
    marked.marked?.removeAttribute('data-at');
    marked.marked = at ?? undefined;
    if (!at || at === document.body) return undefined;
    at.setAttribute('data-at', '');
    const ringed = at.closest<HTMLElement>('.cm-editor') ?? at;
    const own = getComputedStyle(ringed);
    let under: Element | null =
      Number.parseFloat(own.outlineOffset) < 0 ? ringed : ringed.parentElement;
    let behind = 'rgba(0, 0, 0, 0)';
    while (behind === 'rgba(0, 0, 0, 0)' && under) {
      behind = getComputedStyle(under).backgroundColor;
      under = under.parentElement ?? (under.getRootNode() as ShadowRoot).host ?? null;
    }
    return { ring: [own.outlineStyle, own.outlineWidth], colour: own.outlineColor, behind };
  });

/** What has the focus has a name, and a ring that can be seen. */
export async function seen(page: Page) {
  const at = await focused(page);
  if (!at) throw new Error('nothing has the focus');
  // The editor's text is found through its shadow root, as any element is.
  const element = page.locator('[data-at]');
  const name = await element.evaluate((each) => {
    // Without what is only for the eye, such as the hint of a key.
    const read = each.cloneNode(true) as Element;
    for (const hidden of read.querySelectorAll('[aria-hidden="true"]')) hidden.remove();
    return (
      each.getAttribute('aria-label') ??
      (each as HTMLSelectElement).labels?.[0]?.textContent ??
      read.textContent?.trim() ??
      ''
    );
  });
  await expect(element, name).toHaveAccessibleName(/\S/);
  // The library marks the editor's focus a moment after the browser gives it.
  await expect.poll(async () => (await focused(page))?.ring, name).toEqual(['solid', '2px']);
  const ring = await focused(page);
  expect(ring?.colour, name).toBe(await token(page, '--focus'));
  expect(contrast(ring?.colour ?? '', ring?.behind ?? ''), name).toBeGreaterThanOrEqual(3);
  return name;
}

/** The stops of Tab from the theme's button round to it again, each seen. */
export async function walk(page: Page, most = 60) {
  const theme = page.getByRole('button', { name: /^Use (dark|light) theme$/ });
  await theme.focus();
  const names: string[] = [];
  for (let press = 0; press < most; press++) {
    await page.keyboard.press('Tab');
    if (!(await focused(page))) continue;
    names.push((await seen(page)).slice(0, 40));
    if (await theme.evaluate((each) => each === document.activeElement)) return names;
  }
  throw new Error(`Tab did not come round: ${names.join(', ')}`);
}

/** The stops of a modal dialog, from the one it opened with, each seen. */
export async function within(page: Page) {
  const names = new Set([(await seen(page)).slice(0, 40)]);
  for (let press = 0; press < 6; press++) {
    await page.keyboard.press('Tab');
    // Past the last stop the focus goes to the browser's own controls.
    if (await focused(page)) names.add((await seen(page)).slice(0, 40));
  }
  return [...names];
}
