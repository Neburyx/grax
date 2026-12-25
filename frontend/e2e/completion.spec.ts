/**
 * What the editor offers while a statement is typed. The names come from a read of the schema that
 * the case answers, but for the one case with a database behind it.
 */
import { expect, type Page } from '@playwright/test';
import { APP } from '../scripts/outputs.ts';
import { test as withDatabase } from './app-page.ts';
import { editor, lines, readable, test } from './editor-page.ts';
import { staticServer } from './static-server.ts';

const LONG = `L${'x'.repeat(600)}`;
const NAMES = {
  labels: ['City', 'Person'],
  relationship_types: ['KNOWS', 'LIKES'],
  property_keys: ['age', 'name'],
};
const FAILED = 'The schema could not be loaded. Completion is off.';

// By the list: the time limit's choices are options too.
const options = (page: Page) =>
  page.getByRole('listbox', { name: 'Completions' }).getByRole('option');
const read = (names: Partial<typeof NAMES>) => ({
  status: 200,
  body: { format_version: 3, ...NAMES, ...names },
});

/**
 * The page with no database: what the case says stands for each read of the schema in turn, the last
 * for those after it, and each statement is answered as a write and kept. Ends with no violation and
 * no error.
 */
async function answered(
  page: Page,
  answers: { status: number; body: object }[],
  use: (statements: string[]) => Promise<void>,
) {
  const server = await staticServer(APP);
  try {
    const errors: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    let reads = 0;
    await page.route(`${server.origin}/schema`, (route) => {
      const { status, body } = answers[Math.min(reads, answers.length - 1)] ?? read({});
      reads += 1;
      return route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) });
    });
    const statements: string[] = [];
    await page.route(`${server.origin}/query`, (route) => {
      const sent = route.request().postDataJSON();
      statements.push(sent.statement);
      const body = { format_version: sent.format_version, handle: sent.query_handle };
      return route.fulfill({
        contentType: 'application/json',
        body: JSON.stringify({ ...body, effective_deadline: null, body: { kind: 'committed' } }),
      });
    });
    await page.goto(server.origin);
    await expect(page.locator('html[data-ready]')).toHaveCount(1);
    // Nothing on the page says that the names are there: asked for until one is offered.
    await expect(async () => {
      await write(page, 'MATCH (n:');
      await expect(options(page).first()).toBeVisible({ timeout: 2_000 });
    }).toPass();
    await use(statements);
    expect([server.violations, errors]).toEqual([[], []]);
  } finally {
    await server.close();
  }
}

/** Puts this in the place of the text by the keys, which is what asks for the list. */
async function write(page: Page, text: string) {
  await editor(page).click();
  // A list left open goes first, so that what is expected is not what was there.
  await page.keyboard.press('Escape');
  await page.keyboard.press('ControlOrMeta+a');
  await page.keyboard.press('Backspace');
  await expect(options(page)).toHaveCount(0);
  await page.keyboard.type(text);
}

/** The list is there, and past the time in which the library takes no `Enter` for it. */
async function open(page: Page, names: string[]) {
  await expect(options(page)).toHaveText(names);
  await page.waitForTimeout(150);
}

/** Longer than the library waits after a key before it asks, so that a list would be there. */
async function none(page: Page) {
  await page.waitForTimeout(500);
  await expect(options(page)).toHaveCount(0);
}

test('`Enter` breaks the line where nothing is offered', async ({ page, app: _ }) => {
  await editor(page).click();
  await page.keyboard.type('RETURN');
  await page.keyboard.press('Enter');
  await page.keyboard.type('1');
  expect(await lines(page)).toBe('RETURN\n1');
});

test('each kind is offered after its character, in the page’s colours', async ({ page }) => {
  await answered(page, [read({})], async () => {
    await write(page, 'MATCH (n:');
    await expect(options(page)).toHaveText(NAMES.labels);
    for (const colorScheme of ['light', 'dark'] as const) {
      await page.emulateMedia({ colorScheme });
      await readable(page, [
        ['.cm-tooltip-autocomplete li:not([aria-selected])', '--text'],
        ['.cm-tooltip-autocomplete li[aria-selected]', '--on-accent'],
      ]);
    }
    for (const [text, names] of [
      ['MATCH (a)-[r:', NAMES.relationship_types],
      ['MATCH (n) RETURN n.', NAMES.property_keys],
      ['MATCH (n {', NAMES.property_keys],
      ['MATCH (n {age: 1, ', NAMES.property_keys],
      ['MATCH (n:Pe', ['Person']],
    ] as const) {
      await write(page, text);
      await expect(options(page), text).toHaveText([...names]);
    }
    await write(page, "RETURN 'n:");
    await none(page);
    await page.keyboard.press('Enter');
    expect(await lines(page)).toBe("RETURN 'n:\n");
  });
});

test('`Enter` takes a name, and `Escape`, `Tab` and `Mod-Enter` take none', async ({ page }) => {
  await answered(page, [read({})], async (statements) => {
    await write(page, 'MATCH (n:');
    await open(page, NAMES.labels);
    await page.keyboard.press('ArrowDown');
    // Held: the second press is a repeat, which is not to break the line.
    await page.keyboard.down('Enter');
    await page.keyboard.down('Enter');
    await page.keyboard.up('Enter');
    await expect(options(page)).toHaveCount(0);
    expect(await lines(page)).toBe('MATCH (n:Person');

    await write(page, 'MATCH (n:rs)');
    for (let step = 0; step < 3; step += 1) await page.keyboard.press('ArrowLeft');
    await page.keyboard.type('Pe');
    await open(page, ['Person']);
    await page.keyboard.press('Enter');
    expect(await lines(page)).toBe('MATCH (n:Person)');

    await write(page, 'MATCH (n:');
    await open(page, NAMES.labels);
    await page.keyboard.press('Shift+Enter');
    expect(await lines(page)).toBe('MATCH (n:\n');

    await write(page, 'MATCH (n:');
    await open(page, NAMES.labels);
    await page.keyboard.press('Escape');
    await expect(options(page)).toHaveCount(0);
    await expect(editor(page)).toBeFocused();
    await page.keyboard.press('Enter');
    expect(await lines(page)).toBe('MATCH (n:\n');

    await write(page, 'MATCH (n:');
    await open(page, NAMES.labels);
    await page.keyboard.press('Tab');
    await expect(editor(page)).not.toBeFocused();
    await expect(options(page)).toHaveCount(0);
    expect(await lines(page)).toBe('MATCH (n:');
    expect(statements).toEqual([]);

    await write(page, 'MATCH (n:Pe');
    await open(page, ['Person']);
    await page.keyboard.press('ControlOrMeta+Enter');
    await expect.poll(() => statements).toEqual(['MATCH (n:Pe']);
    await expect(options(page)).toHaveCount(0);
    expect(await lines(page)).toBe('MATCH (n:Pe');

    // Far enough to the right that the list is not over the button.
    const far = `RETURN '${'a'.repeat(60)}' MATCH (n:`;
    await write(page, far);
    await open(page, NAMES.labels);
    await page.getByRole('button', { name: 'Run', exact: true }).click();
    await expect.poll(() => statements).toEqual(['MATCH (n:Pe', far]);
    await expect(options(page)).toHaveCount(0);
  });
});

test('`Enter` breaks the line after a name written whole', async ({ page }) => {
  await answered(page, [read({ property_keys: ['age', 'name', 'name_full'] })], async () => {
    for (const [text, names] of [
      ['MATCH (n) RETURN n.age', ['age']],
      ['MATCH (n) RETURN n.name', ['name', 'name_full']],
    ] as const) {
      await write(page, text);
      await open(page, [...names]);
      await page.keyboard.press('Enter');
      await expect(options(page)).toHaveCount(0);
      expect(await lines(page)).toBe(`${text}\n`);
    }
    await write(page, 'MATCH (n) RETURN n.name');
    await open(page, ['name', 'name_full']);
    await page.keyboard.press('ArrowDown');
    await page.keyboard.press('Enter');
    expect(await lines(page)).toBe('MATCH (n) RETURN n.name_full');
  });
});

test('`Tab` passes a list long enough to scroll, both ways', async ({ page }) => {
  const labels = Array.from({ length: 12 }, (_, at) => `Label${at + 10}`);
  await answered(page, [read({ labels })], async () => {
    for (const [key, name] of [
      ['Tab', /^Run$/],
      ['Shift+Tab', /^Use (dark|light) theme$/],
    ] as const) {
      await write(page, 'MATCH (n:');
      await open(page, labels);
      await page.keyboard.press(key);
      await expect(page.getByRole('button', { name })).toBeFocused();
      await expect(options(page)).toHaveCount(0);
    }
  });
});

test('only names that can be written are offered, a long one bounded and whole', async ({
  page,
}) => {
  const labels = [
    '<img src=x onerror=alert(1)>',
    '<script>alert(1)</script>',
    'RETURN',
    'null',
    'two words',
    'a\u202eb',
    'a\u0000b',
    LONG,
  ];
  await answered(page, [read({ labels })], async () => {
    await write(page, 'MATCH (n:');
    await open(page, [`${LONG.slice(0, 200)}…`]);
    const drawn = await options(page).evaluate((option) => ({
      wide: option.getBoundingClientRect().width,
      cut: option.scrollWidth > option.clientWidth,
      elements: option.querySelectorAll('img, script').length,
    }));
    expect(drawn.wide).toBeLessThanOrEqual(420);
    expect(drawn.cut).toBe(true);
    expect(drawn.elements).toBe(0);
    await page.keyboard.press('Enter');
    expect(await lines(page)).toBe(`MATCH (n:${LONG}`);
  });
});

test('nothing is offered once the schema can no longer be read', async ({ page }) => {
  await answered(page, [read({}), { status: 503, body: {} }], async (statements) => {
    await write(page, 'MATCH (n:');
    await expect(options(page)).toHaveText(NAMES.labels);
    // A write is followed by a second read, which fails.
    await write(page, 'CREATE ()');
    await page.keyboard.press('ControlOrMeta+Enter');
    await expect(page.getByText(FAILED)).toBeVisible();
    await write(page, 'MATCH (n:');
    await none(page);
    await page.keyboard.press('Control+Space');
    await none(page);
    await page.keyboard.press('Enter');
    expect(await lines(page)).toBe('MATCH (n:\n');
    expect(statements).toEqual(['CREATE ()']);
  });
});

withDatabase(
  'the names of a database are offered once a write has made them',
  async ({ page, app: _ }) => {
    await write(page, 'CREATE (:Painter {born: 1})-[:TAUGHT]->(:Painter)');
    await page.keyboard.press('ControlOrMeta+Enter');
    await expect(page.getByRole('article').getByRole('heading')).toHaveText(/^Saved/);
    for (const [text, name] of [
      ['MATCH (n:Pain', 'Painter'],
      ['MATCH ()-[r:TAU', 'TAUGHT'],
      ['MATCH (n) RETURN n.bor', 'born'],
    ] as const) {
      // The read that follows the write may still be on its way: asked until it is there.
      await expect(async () => {
        await write(page, text);
        await expect(options(page)).toHaveText([name], { timeout: 2_000 });
      }).toPass();
    }
  },
);
