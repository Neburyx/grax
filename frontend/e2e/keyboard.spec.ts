/**
 * The console's controls by keyboard. The walk by Tab, which finds each stop named and ringed, and
 * the accessibility check of the states are made in both themes; the keys are worked in one.
 */
import { join } from 'node:path';
import AxeBuilder from '@axe-core/playwright';
import { expect, type Locator, type Page } from '@playwright/test';
import { APP, OUTPUT } from '../scripts/outputs.ts';
import { contrast, editor, lines, paste, readable, token } from './editor-page.ts';
import { resendProxy } from './resend-proxy.ts';
import { withServer } from './served.ts';
import { staticServer } from './static-server.ts';

type Proxy = Awaited<ReturnType<typeof resendProxy>>;

/** The application with a proxy before its database; no violation and no error at the end. */
const test = withServer.extend<{ network: Proxy }>({
  network: async ({ page, database }, use) => {
    const network = await resendProxy(database);
    const server = await staticServer(APP, network.origin);
    const errors: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    try {
      await page.goto(server.origin);
      await expect(page.locator('html[data-ready]')).toHaveCount(1);
      await use(network);
      expect([server.violations, errors]).toEqual([[], []]);
    } finally {
      await network.close();
      await server.close();
    }
  },
});

const SCHEMES = ['light', 'dark'] as const;
const button = (page: Page, name: string) => page.getByRole('button', { name, exact: true });
const newest = (page: Page) => page.getByRole('article').first();
const heading = (page: Page) => newest(page).getByRole('heading');

/** Pastes the statement over what the editor holds and runs it by its keys. */
async function run(page: Page, statement: string) {
  const cards = page.getByRole('article');
  const before = await cards.count();
  await editor(page).focus();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.keyboard.press('ControlOrMeta+Enter');
  await expect(cards).toHaveCount(before + 1);
}

/** Nothing on the page has an accessibility fault of WCAG's levels A and AA, in either theme. */
async function checked(page: Page, state: string) {
  for (const colorScheme of SCHEMES) {
    await page.emulateMedia({ colorScheme });
    const { violations, incomplete } = await new AxeBuilder({ page })
      // A second page to finish in, and the fetching of style sheets, are both refused here.
      .setLegacyMode(true)
      .options({ preload: false })
      .withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa'])
      .analyze();
    const found = violations.map(({ id, nodes }) => [id, nodes.map(({ target }) => target)]);
    expect(found, `${state}, ${colorScheme}`).toEqual([]);
    // Only a contrast is left undecided, and only for one of these reasons.
    const unsure = incomplete.flatMap(({ id, nodes }) =>
      nodes.flatMap(({ any, target }) => {
        const said = `${id}: ${any.map(({ data }) => data?.messageKey).join()}`;
        return UNSURE.has(said) ? [] : [`${said} at ${target.join(' ')}`];
      }),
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
const focused = (page: Page) =>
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
async function seen(page: Page) {
  const at = await focused(page);
  if (!at) throw new Error('nothing has the focus');
  // The editor's text is found through its shadow root, as any element is.
  const element = page.locator('[data-at]');
  const name = await element.evaluate(
    (each) =>
      each.getAttribute('aria-label') ??
      (each as HTMLSelectElement).labels?.[0]?.textContent ??
      each.textContent?.trim() ??
      '',
  );
  await expect(element, name).toHaveAccessibleName(/\S/);
  // The library marks the editor's focus a moment after the browser gives it.
  await expect.poll(async () => (await focused(page))?.ring, name).toEqual(['solid', '2px']);
  const ring = await focused(page);
  expect(ring?.colour, name).toBe(await token(page, '--focus'));
  expect(contrast(ring?.colour ?? '', ring?.behind ?? ''), name).toBeGreaterThanOrEqual(3);
  return name;
}

/**
 * The controls that are being added to the editor's actions and to a card. Each is seen as every
 * stop is; the list below does not ask for them yet.
 */
const ADDED = /^(Parameters|Save statement|(Download|Pin|Unpin) result \d+)$/;

/** The stops of Tab from the theme's button round to it again, each seen. */
async function walk(page: Page) {
  const theme = page.getByRole('button', { name: /^Use (dark|light) theme$/ });
  await theme.focus();
  const names: string[] = [];
  for (let press = 0; press < 60; press++) {
    await page.keyboard.press('Tab');
    if (!(await focused(page))) continue;
    names.push((await seen(page)).slice(0, 40));
    if (await theme.evaluate((each) => each === document.activeElement)) return names;
  }
  throw new Error(`Tab did not come round: ${names.join(', ')}`);
}

/** In both themes, wide and narrow, with the focus on this. */
async function picture(page: Page, name: string, on: Locator) {
  for (const colorScheme of SCHEMES) {
    await page.emulateMedia({ colorScheme });
    for (const width of [1440, 800]) {
      await page.setViewportSize({ width, height: 900 });
      await on.focus();
      const file = `keyboard-${colorScheme}-${width}-${name}.png`;
      await page.screenshot({ path: join(OUTPUT, 'screenshots', file) });
    }
  }
}

const COLUMNS = Array.from({ length: 101 }, (_, n) => `1 AS c${n}`).join(', ');
const LONG = `RETURN '${'x'.repeat(100_001)}' AS long`;
const PLAN = `EXPLAIN CREATE (:Planned {v: '${'x'.repeat(12_000)}END'})`;

test('every control is reached by Tab, is named, and shows where the focus is', async ({
  page,
  network: _,
}) => {
  test.setTimeout(180_000);
  await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
  await checked(page, 'empty');
  await run(page, PLAN);
  await expect(heading(page)).toHaveText('Complete');
  await run(page, `RETURN ${COLUMNS}`);
  await expect(heading(page)).toHaveText('Complete');
  await run(page, 'MATCH (');
  await expect(heading(page)).toHaveText('Failed');
  await checked(page, 'results');

  for (const colorScheme of SCHEMES) {
    await page.emulateMedia({ colorScheme });
    const theme = `Use ${colorScheme === 'dark' ? 'light' : 'dark'} theme`;
    const stops = (await walk(page)).filter((name) => !ADDED.test(name));
    expect(stops, colorScheme).toEqual([
      'Statement',
      'Run',
      'Read-only',
      'Time limit',
      'Put in editor: result 3',
      'Close result 3',
      'Statement of result 2',
      'Table',
      'Previous columns of result 2',
      'Next columns of result 2',
      '1',
      'Fold result 2',
      'Put in editor: result 2',
      'Close result 2',
      'Statement of result 1',
      'Result 1 as JSON',
      'Whole line 2',
      'Fold result 1',
      'Put in editor: result 1',
      'Close result 1',
      'Schema',
      'History',
      'Saved',
      theme,
    ]);
  }
  await picture(page, 'statement', page.getByRole('group', { name: 'Statement of result 2' }));
});

test('the keys work what Tab reaches, and a dialog gives the focus back', async ({
  page,
  network,
}) => {
  test.setTimeout(180_000);
  const readOnly = page.getByRole('switch', { name: 'Read-only' });

  // The plan's cut line, whole and back.
  await run(page, PLAN);
  await expect(heading(page)).toHaveText('Complete');
  const whole = page.getByRole('button', { name: /^Whole line/ }).first();
  await whole.press('Enter');
  await expect(button(page, 'Close details')).toBeFocused();
  await seen(page);
  await page.keyboard.press('Tab');
  expect(await seen(page)).toBe('Whole text');
  await checked(page, 'a whole line');
  await page.keyboard.press('Escape');
  await expect(whole).toBeFocused();

  // A value read in parts, from its cell.
  await run(page, LONG);
  await expect(heading(page)).toHaveText('Complete');
  await newest(page).locator('td[data-row]').first().focus();
  await page.keyboard.press('Enter');
  await expect(button(page, 'Close details')).toBeFocused();
  await page.keyboard.press('Tab');
  expect(await seen(page)).toBe('Previous part');
  await page.keyboard.press('Tab');
  expect(await seen(page)).toBe('Next part');
  await page.keyboard.press('Enter');
  await expect(page.locator('.details .count')).toHaveText('Part 2 of 2');
  for (const colorScheme of SCHEMES) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [
      ['.pager button[aria-disabled="true"]', '--text-2'],
      ['.pager button[aria-disabled="false"]', '--text'],
      ['.details .count', '--text-2'],
      ['.tabs button[aria-selected="true"]', '--text'],
      ['.tabs button[aria-selected="false"]', '--text'],
      ['#limit-said', '--text-2'],
      ['label[for="limit"]', '--text'],
      ['select', '--text'],
      ['.switch', '--text'],
      ['.rail button', '--text-2'],
      ['.card pre .statement', '--text-2'],
      ['.card pre .more', '--text-2'],
    ]);
  }
  await checked(page, 'a value in parts');
  await picture(page, 'part', page.locator('.details pre'));
  await button(page, 'Close details').press('Enter');

  // The switch, by Space; read mode takes the time limit away and marks its results.
  await readOnly.press('Space');
  await expect(readOnly).toHaveAttribute('aria-checked', 'true');
  await expect(page.getByLabel('Time limit')).toHaveCount(0);
  await run(page, 'RETURN 1 AS v');
  await expect(heading(page)).toHaveText('Complete');
  for (const colorScheme of SCHEMES) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [
      ['.switch', '--text'],
      ['.lock', '--accent-text'],
      ['.card .tag', '--accent-text'],
    ]);
  }
  await checked(page, 'read-only');
  await readOnly.press('Space');

  // Fold by Space and back.
  await button(page, 'Fold result 3').press('Space');
  await button(page, 'Unfold result 3').press('Enter');
  await expect(button(page, 'Fold result 3')).toBeFocused();

  // The dialog opens with Cancel, keeps the focus, and gives it back.
  for (const leave of ['Escape', 'Cancel', 'Run and measure']) {
    await editor(page).focus();
    await page.keyboard.press('ControlOrMeta+a');
    await paste(page, 'PROFILE RETURN 1');
    await page.keyboard.press('ControlOrMeta+Enter');
    await expect(button(page, 'Cancel')).toBeFocused();
    await seen(page);
    const inside = new Set<string>();
    for (let press = 0; press < 4; press++) {
      await page.keyboard.press('Tab');
      if (await focused(page)) inside.add(await seen(page));
    }
    expect([...inside].sort()).toEqual(['Cancel', 'Run and measure']);
    await checked(page, 'the question of PROFILE');
    if (leave === 'Escape') await page.keyboard.press('Escape');
    else {
      // Round by Tab to the one that is wanted, as a person would go.
      await expect(async () => {
        await page.keyboard.press('Tab');
        await expect(button(page, leave)).toBeFocused({ timeout: 100 });
      }).toPass();
      await page.keyboard.press('Enter');
    }
    await expect(page.getByRole('dialog')).toHaveCount(0);
    await expect(editor(page)).toBeFocused();
  }
  await expect(heading(page)).toHaveText('Complete');
  await expect(newest(page).locator('.statement')).toHaveText('PROFILE RETURN 1');

  // The statement goes back to the editor by key.
  await editor(page).focus();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, 'RETURN 0 AS other');
  await newest(page)
    .getByRole('button', { name: /^Put in editor/ })
    .focus();
  await page.keyboard.press('Enter');
  await expect(editor(page)).toBeFocused();
  expect(await lines(page)).toBe('PROFILE RETURN 1');

  // A run that is held: it says so, its mark stands still where asked, and Stop is by key.
  // A raised limit, chosen by key: the run is not given up while the checks below are made.
  const limit = page.getByLabel('Time limit');
  await limit.focus();
  await page.keyboard.press('6');
  await expect(limit).toHaveValue('60000');
  network.plan('hold');
  await run(page, 'RETURN 2 AS v');
  await expect(heading(page)).toHaveText('Running');
  const moving = newest(page).locator('.end .go');
  await expect(moving).toHaveCSS('animation-name', 'go');
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await expect(moving).toHaveCSS('animation-name', 'none');
  await page.emulateMedia({ reducedMotion: 'no-preference' });
  await newest(page)
    .getByRole('button', { name: /^Stop result/ })
    .focus();
  await seen(page);
  await checked(page, 'running');
  await page.keyboard.press('Enter');
  // The words of a Stop that no end answered, not those of a limit that ran out.
  await expect(newest(page).locator('p').first()).toHaveText(
    'Stopped waiting for the answer. The page asked the server to cancel; the statement may still be running there.',
    { timeout: 30_000 },
  );
  await expect(newest(page)).toBeFocused();
  await seen(page);
});

/** Answers the next statement as past its time limit, in the page's version or a later one. */
const EXPIRED = {
  code: 'DEADLINE_EXCEEDED',
  message: 'The operation deadline expired before commit.',
};
const answer = (page: Page, later = 0) =>
  page.context().route(
    '**/query',
    (route) => {
      const { format_version: version } = route.request().postDataJSON();
      return route.fulfill({
        contentType: 'application/json',
        body: JSON.stringify({ format_version: version + later, ...EXPIRED }),
      });
    },
    { times: 1 },
  );

test('the offer after a time limit, and the request to reload, are worked by key', async ({
  page,
  network: _,
}) => {
  await answer(page);
  await run(page, 'RETURN 1 AS v');
  await expect(heading(page)).toHaveText('Time limit reached');
  const offer = button(page, 'Turn on Read-only, offered by result 1');
  await offer.focus();
  await seen(page);
  await checked(page, 'a time limit');
  await page.keyboard.press('Enter');
  await expect(page.getByRole('switch', { name: 'Read-only' })).toHaveAttribute(
    'aria-checked',
    'true',
  );
  await expect(newest(page)).toBeFocused();

  await answer(page, 1);
  await run(page, 'RETURN 2 AS v');
  const reload = button(page, 'Reload');
  await reload.focus();
  for (const colorScheme of SCHEMES) {
    await page.emulateMedia({ colorScheme });
    await seen(page);
    await readable(page, [
      ['.stale p', '--text'],
      ['.stale button', '--text'],
    ]);
  }
  await checked(page, 'stale');
  const loaded = page.waitForEvent('load');
  await page.keyboard.press('Enter');
  await loaded;
  await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
});

test('a statement is a Tab stop only while it has more than it shows', async ({
  page,
  network: _,
}) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await run(page, `RETURN '${'x'.repeat(185)}' AS v`);
  await expect(heading(page)).toHaveText('Complete');
  const statement = page.getByRole('group', { name: 'Statement of result 1' });
  const taller = () => statement.evaluate((box) => box.scrollHeight > box.clientHeight);
  expect(await taller()).toBe(false);
  await expect(statement).not.toHaveAttribute('tabindex');
  // Far narrower than the text needs, so that no difference of fonts keeps it in three lines.
  await page.setViewportSize({ width: 500, height: 900 });
  await expect.poll(taller).toBe(true);
  await expect(statement).toHaveAttribute('tabindex', '0');
  await page.setViewportSize({ width: 1440, height: 900 });
  await expect.poll(taller).toBe(false);
  await expect(statement).not.toHaveAttribute('tabindex');
});
