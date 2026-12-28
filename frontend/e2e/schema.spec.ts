/** The schema's drawer. */
import { expect, type Page } from '@playwright/test';
import { test } from './app-page.ts';
import { editor, lines, paste } from './editor-page.ts';

interface Names {
  labels?: string[];
  relationship_types?: string[];
  property_keys?: string[];
}

const AGAIN = 'Reload this page to read the schema again.';
const opener = (page: Page) => page.getByRole('button', { name: 'Schema', exact: true });
const drawer = (page: Page) => page.getByRole('complementary', { name: 'Schema' });
const refresh = (page: Page) => drawer(page).getByRole('button', { name: 'Refresh', exact: true });
const list = (page: Page, name: string) => drawer(page).getByRole('list', { name, exact: true });
const named = (page: Page, kind: string) => list(page, kind).getByRole('button');

const document = (names: Names, version = 3) =>
  JSON.stringify({
    format_version: version,
    labels: [],
    relationship_types: [],
    property_keys: [],
    ...names,
  });

/** Each read of the schema from now on is answered with the next of these, the last staying. */
async function answered(page: Page, ...answers: string[]) {
  let at = 0;
  await page.route('**/schema', (route) =>
    route.fulfill({
      contentType: 'application/json',
      body: answers[Math.min(at++, answers.length - 1)] ?? '',
    }),
  );
}

/** Opens the drawer and has it show the first of these answers. */
async function shown(page: Page, ...answers: string[]) {
  await answered(page, ...answers);
  await opener(page).click();
  await refresh(page).click();
}

/** Counts the reads of the schema that the page asks for, from now on. */
async function counted(page: Page) {
  await page.evaluate(() => {
    const real = window.fetch;
    Object.assign(window, { schemaReads: 0 });
    window.fetch = (input, init) => {
      if (input === '/schema') (window as unknown as { schemaReads: number }).schemaReads++;
      return real(input, init);
    };
  });
  return () => page.evaluate(() => (window as unknown as { schemaReads: number }).schemaReads);
}

async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
}

test('the rail opens the drawer of Schema, by its name, and nothing is read', async ({
  page,
  app: _,
}) => {
  const reads = await counted(page);
  await opener(page).click();
  await expect(drawer(page)).toBeFocused();
  await expect(opener(page)).toHaveAttribute('aria-expanded', 'true');
  await expect(refresh(page)).toBeVisible();
  expect(await reads()).toBe(0);
  await refresh(page).click();
  expect(await reads()).toBe(1);
});

test('writes a chosen property key at the cursor, and runs nothing', async ({ page, app }) => {
  await shown(
    page,
    document({ labels: ['Person'], relationship_types: ['KNOWS'], property_keys: ['age'] }),
  );
  await expect(named(page, 'Labels')).toHaveText(['Person']);
  await expect(named(page, 'Relationship types')).toHaveText(['KNOWS']);
  await expect(named(page, 'Property keys')).toHaveText(['age']);
  await write(page, 'RETURN n.');
  const age = drawer(page).getByRole('button', { name: 'Write age at the cursor' });
  await expect(age).toHaveAttribute('title', 'Write age at the cursor');
  await age.click();
  await expect(editor(page)).toBeFocused();
  await expect.poll(() => lines(page)).toBe('RETURN n.age');
  await page.keyboard.press('ControlOrMeta+z');
  await expect.poll(() => lines(page)).toBe('RETURN n.');
  expect(app.sent).toHaveLength(0);
});

test('puts a query for a chosen label or type in place of the text, and runs nothing', async ({
  page,
  app,
}) => {
  await shown(page, document({ labels: ['Person'], relationship_types: ['KNOWS'] }));
  await write(page, 'draft');
  const undone = async () => {
    await page.keyboard.press('ControlOrMeta+z');
    await expect.poll(() => lines(page)).toBe('draft');
  };
  for (const [name, query] of [
    ['Person', 'MATCH (n:Person) RETURN n LIMIT 25'],
    ['KNOWS', 'MATCH (a)-[r:KNOWS]->(b) RETURN a, r, b LIMIT 25'],
  ] as const) {
    const chip = drawer(page).getByRole('button', { name: `Write a query for ${name}` });
    await expect(chip).toHaveAttribute('title', `Write a query for ${name}`);
    await chip.click();
    await expect(editor(page)).toBeFocused();
    await expect.poll(() => lines(page)).toBe(query);
    // The cursor is at the end.
    await page.keyboard.type(';');
    await expect.poll(() => lines(page)).toBe(`${query};`);
    await page.keyboard.press('ControlOrMeta+z');
    await expect.poll(() => lines(page)).toBe(query);
    await undone();

    // Held or pressed twice, it is written once: one undo gives the text back.
    await chip.focus();
    for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
    await page.keyboard.up('Enter');
    await expect.poll(() => lines(page)).toBe(query);
    await undone();
    await chip.dblclick();
    await expect(editor(page)).toBeFocused();
    await expect.poll(() => lines(page)).toBe(query);
    await undone();
  }
  expect(app.sent).toHaveLength(0);
});

test('shuts a drawer that lies over the page once it has written', async ({ page, app: _ }) => {
  await page.setViewportSize({ width: 800, height: 700 });
  await shown(page, document({ labels: ['Person'] }));
  await drawer(page).getByRole('button', { name: 'Write a query for Person' }).click();
  await expect(drawer(page)).toHaveCount(0);
  await expect(editor(page)).toBeFocused();
  await expect.poll(() => lines(page)).toBe('MATCH (n:Person) RETURN n LIMIT 25');
});

test('shows what Refresh reads, and nothing of what was there', async ({ page, app: _ }) => {
  await shown(
    page,
    document({ labels: ['Before'], property_keys: ['old'] }),
    document({ labels: ['After'] }),
  );
  await expect(named(page, 'Labels')).toHaveText(['Before']);
  await refresh(page).click();
  await expect(named(page, 'Labels')).toHaveText(['After']);
  await expect(list(page, 'Property keys')).toHaveCount(0);
  await expect(drawer(page).getByText('None yet.')).toHaveCount(2);
});

test('reads again by itself after a write, from the database', async ({ page, app: _ }) => {
  await opener(page).click();
  await write(page, 'CREATE (:DrawerLabel {drawerKey: 1})-[:DRAWER_TYPE]->()');
  await page.getByRole('button', { name: 'Run', exact: true }).click();
  for (const [kind, name] of [
    ['Labels', 'DrawerLabel'],
    ['Relationship types', 'DRAWER_TYPE'],
    ['Property keys', 'drawerKey'],
  ] as const) {
    // The database is shared with other specs, whose names may fill pages; the newest are last.
    const next = drawer(page).getByRole('button', { name: `Next ${kind.toLowerCase()}` });
    await expect(async () => {
      while ((await next.count()) && (await next.getAttribute('aria-disabled')) === 'false') {
        await next.click();
      }
      const says =
        kind === 'Property keys' ? `Write ${name} at the cursor` : `Write a query for ${name}`;
      await expect(list(page, kind).getByRole('button', { name: says, exact: true })).toBeVisible({
        timeout: 1_000,
      });
    }).toPass();
  }
});

test('draws a hostile name as text, and a long one cut but written whole', async ({
  page,
  app: _,
}) => {
  const hostile = '<img src=x onerror=alert(1)>\u202e';
  const long = 'L'.repeat(1_000);
  // Nothing quotes a name, so one with a quote, a backtick or a control has no button.
  const odd = ["a'b", 'a"b', 'a`b', 'a\u0001b'];
  await shown(page, document({ labels: [hostile, long, '  ', 'two words', '1st', ...odd] }));
  const items = list(page, 'Labels').getByRole('listitem');
  const no = 'cannot be written in a statement';
  await expect(items).toHaveText([
    `<img src=x onerror=alert(1)>\\u202E ${no}`,
    `${'L'.repeat(24)}…${'L'.repeat(24)}`,
    `blank name    ${no}`,
    `two words ${no}`,
    `1st ${no}`,
    `a'b ${no}`,
    `a"b ${no}`,
    `a\`b ${no}`,
    `a\\u0001b ${no}`,
  ]);
  await expect(drawer(page).locator('bdi .escaped')).toHaveText(['\\u202E', '\\u0001']);
  await expect(drawer(page).locator('img')).toHaveCount(0);
  // The long one alone can be written.
  await expect(named(page, 'Labels')).toHaveCount(1);
  // Spoken and hovered, more of it than is drawn.
  const says = `Write a query for ${'L'.repeat(100)}…${'L'.repeat(99)}`;
  await expect(named(page, 'Labels')).toHaveAttribute('title', says);
  await expect(named(page, 'Labels')).toHaveAttribute('aria-label', says);
  await named(page, 'Labels').click();
  await expect.poll(() => lines(page)).toBe(`MATCH (n:${long}) RETURN n LIMIT 25`);
});

test('draws a reserved word as a name that cannot be written', async ({ page, app: _ }) => {
  await shown(page, document({ labels: ['RETURN', 'null', 'Person'] }));
  const no = 'cannot be written in a statement';
  await expect(list(page, 'Labels').getByRole('listitem')).toHaveText([
    `RETURN ${no}`,
    `null ${no}`,
    'Person',
  ]);
  await expect(named(page, 'Labels')).toHaveText(['Person']);
});

test('says of a Refresh that finds nothing new, or that fails again', async ({ page, app: _ }) => {
  // What each read from now on is answered with, `undefined` being a refusal.
  let body: string | undefined = document({ labels: ['Refreshed'] });
  await page.route('**/schema', (route) =>
    route.fulfill({
      status: body === undefined ? 503 : 200,
      contentType: 'application/json',
      body: body ?? '{}',
    }),
  );
  const state = drawer(page).locator('.schema-state');
  const same = 'Nothing new since the last read.';
  await opener(page).click();
  // The first press finds other names than the page's own read did.
  await refresh(page).click();
  await expect(named(page, 'Labels')).toHaveText(['Refreshed']);
  await expect(state).toHaveText('');
  await refresh(page).click();
  await expect(state).toHaveText(same);
  body = document({ labels: ['Movie'] });
  await refresh(page).click();
  await expect(named(page, 'Labels')).toHaveText(['Movie']);
  await expect(state).toHaveText('');
  body = undefined;
  await refresh(page).click();
  await expect(state).toHaveText('The schema could not be loaded.');
  await refresh(page).click();
  await expect(state).toHaveText('The schema still could not be loaded.');
  body = document({ labels: ['Movie'] });
  await refresh(page).click();
  await expect(named(page, 'Labels')).toHaveText(['Movie']);
  await expect(state).toHaveText('');
});

test('draws a page of 50,000 names, and reaches the others', async ({ page, app: _ }) => {
  const labels = Array.from({ length: 50_000 }, (_, at) => `n${at}`);
  await shown(page, document({ labels }), document({ labels: ['only'] }));
  const names = named(page, 'Labels');
  const previous = drawer(page).getByRole('button', { name: 'Previous labels' });
  const next = drawer(page).getByRole('button', { name: 'Next labels' });
  await expect(names).toHaveCount(100);
  await expect(drawer(page).getByText('1–100 of 50,000')).toBeVisible();
  await expect(previous).toHaveAttribute('aria-disabled', 'true');
  await next.click();
  await expect(names.first()).toHaveText('n100');
  await expect(names).toHaveCount(100);
  await expect(next).toBeFocused();
  await previous.click();
  await expect(names.first()).toHaveText('n0');
  await next.click();
  // A shorter list under a later page.
  await refresh(page).click();
  await expect(names).toHaveText(['only']);
  await expect(next).toHaveCount(0);
});

test('says that it has not been read, and that it could not be', async ({ page, app: _ }) => {
  let answer = (_status: number) => {};
  const held = new Promise<number>((done) => {
    answer = done;
  });
  let reads = 0;
  await page.route('**/schema', async (route) => {
    const status = reads++ === 0 ? await held : 200;
    await route.fulfill({
      status,
      contentType: 'application/json',
      body: status === 200 ? document({ labels: ['Person'] }) : '{}',
    });
  });
  await page.reload();
  await opener(page).click();
  await expect(drawer(page).locator('.schema-state')).toHaveText(
    'The schema has not been read yet.',
  );
  answer(503);
  await expect(drawer(page).locator('.schema-state')).toHaveText('The schema could not be loaded.');
  await refresh(page).click();
  await expect(named(page, 'Labels')).toHaveText(['Person']);
  await expect(drawer(page).locator('.schema-state')).toHaveText('');
});

test('reads nothing more once the page is stale', async ({ page, app: _ }) => {
  await shown(page, document({ labels: ['Person'] }), document({}, 4));
  await expect(refresh(page)).toHaveAttribute('aria-disabled', 'false');
  await refresh(page).click();
  await expect(page.getByRole('button', { name: 'Reload' })).toBeVisible();
  await expect(refresh(page)).toHaveAttribute('aria-disabled', 'true');
  await expect(drawer(page).locator('.schema-state')).toHaveText(AGAIN);
  // What was read can still be used.
  await expect(named(page, 'Labels')).toHaveText(['Person']);
  const reads = await counted(page);
  await refresh(page).click({ force: true });
  expect(await reads()).toBe(0);
  // And it is inactive in a drawer opened afterwards.
  await opener(page).click();
  await opener(page).click();
  await expect(refresh(page)).toHaveAttribute('aria-disabled', 'true');
});

test('says in the drawer that the page is stale, where the drawer covers the page', async ({
  page,
  app: _,
}) => {
  await page.setViewportSize({ width: 800, height: 700 });
  await shown(page, document({ labels: ['Person'] }), document({}, 4));
  await expect(named(page, 'Labels')).toHaveText(['Person']);
  await expect(drawer(page).getByText(AGAIN)).toHaveCount(0);
  await refresh(page).click();
  await expect(drawer(page).getByText(AGAIN)).toBeInViewport({ ratio: 1 });
});

test('says nothing while Refresh asks again, and then says it again', async ({ page, app: _ }) => {
  let body: string | undefined;
  /** While set, an answer waits for the case. */
  let hold = false;
  const held: (() => void)[] = [];
  await page.route('**/schema', async (route) => {
    if (hold) {
      await new Promise<void>((done) => held.push(done));
    }
    await route.fulfill({
      status: body === undefined ? 503 : 200,
      contentType: 'application/json',
      body: body ?? '{}',
    });
  });
  const state = drawer(page).locator('.schema-state');
  /** Presses Refresh for what has been said already: nothing until the answer, then it again. */
  const again = async (said: string) => {
    await expect(state).toHaveText(said);
    hold = true;
    await refresh(page).click();
    await expect.poll(() => held.length).toBe(1);
    await expect(state).toHaveText('');
    hold = false;
    held.pop()?.();
    await expect(state).toHaveText(said);
  };
  await opener(page).click();
  await refresh(page).click();
  await expect(state).toHaveText('The schema could not be loaded.');
  await refresh(page).click();
  await again('The schema still could not be loaded.');
  body = document({ labels: ['Refreshed'] });
  await refresh(page).click();
  await expect(named(page, 'Labels')).toHaveText(['Refreshed']);
  await refresh(page).click();
  await again('Nothing new since the last read.');
});

/** Names enough for two pages, and no more. */
const many = (letter: string) => Array.from({ length: 150 }, (_, at) => `${letter}${at}`);

test('stays on Next at the last page', async ({ page, app: _ }) => {
  await shown(page, document({ labels: many('n') }));
  const next = drawer(page).getByRole('button', { name: 'Next labels' });
  await next.click();
  await expect(drawer(page).getByRole('status').filter({ hasText: 'of' })).toHaveText(
    '101–150 of 150',
  );
  await expect(named(page, 'Labels')).toHaveCount(50);
  await expect(next).toHaveAttribute('aria-disabled', 'true');
  await expect(next).toBeFocused();
});

test('gives Refresh the focus of a button that a new list takes away', async ({ page, app: _ }) => {
  const answers = [many('n'), many('m'), ['only']].map((labels) => document({ labels }));
  /** Every read after the first waits for the case. */
  let release = () => {};
  let at = 0;
  await page.route('**/schema', async (route) => {
    const read = at++;
    if (read > 0) {
      await new Promise<void>((done) => {
        release = done;
      });
    }
    await route.fulfill({ contentType: 'application/json', body: answers[read] ?? '' });
  });
  await opener(page).click();
  await refresh(page).click();
  for (const gone of [
    named(page, 'Labels').first(),
    drawer(page).getByRole('button', { name: 'Next labels' }),
  ]) {
    await expect(gone).toBeVisible();
    const before = at;
    await refresh(page).click();
    await expect.poll(() => at).toBe(before + 1);
    await gone.focus();
    await expect(gone).toBeFocused();
    release();
    await expect(refresh(page)).toBeFocused();
  }
  await expect(named(page, 'Labels')).toHaveText(['only']);
});

test('reads once for a held Enter and for a double click', async ({ page, app: _ }) => {
  await shown(page, document({ labels: ['Person'] }));
  await expect(named(page, 'Labels')).toHaveText(['Person']);
  const reads = await counted(page);
  await refresh(page).focus();
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  expect(await reads()).toBe(1);
  await refresh(page).dblclick();
  expect(await reads()).toBe(2);
});
