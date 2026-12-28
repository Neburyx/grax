/** A plan as the page draws it, from a server: explained, and profiled. */
import { randomUUID } from 'node:crypto';
import { expect, type Page } from '@playwright/test';
import { test } from './app-page.ts';
import { editor, paste, readable, token } from './editor-page.ts';
import { ALL, reach, shown } from './reach.ts';

/** A statement whose plan has a step under another. */
const create = () => `CREATE (:L${randomUUID().replaceAll('-', '')})`;
/** To stand inside a string of an answer. */
const inside = (text: string) => JSON.stringify(text).slice(1, -1);
/** Past the dialog that PROFILE asks, to the card's end. */
async function measured(page: Page, statement: string) {
  await run(page, `PROFILE ${statement}`);
  await page
    .getByRole('dialog', { name: 'Profile runs the statement' })
    .getByRole('button', { name: 'Run and measure' })
    .click();
  await expect(newest(page).getByRole('heading')).toHaveText('Complete');
}
/** Where each figure of a column ends, and whether any has more than its width shows. */
const column = (page: Page, at: number) =>
  plan(page)
    .locator(`.figure:nth-child(${at})`)
    .evaluateAll((all) => ({
      ends: [...new Set(all.map((one) => Math.round(one.getBoundingClientRect().right)))],
      // By more than the pixel that rounding of a fraction gives.
      over: all.filter((one) => one.scrollWidth > one.clientWidth + 1).length,
    }));
async function run(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
}
const newest = (page: Page) => page.getByRole('article').first();
const plan = (page: Page) => newest(page).getByRole('region', { name: /^Plan of result \d+$/ });
/** The names of the steps, from the JSON view of the same card, in its order. */
async function named(page: Page) {
  await newest(page).getByRole('tab', { name: 'JSON' }).click();
  const lines = await newest(page).locator('.line').allTextContents();
  await newest(page).getByRole('tab', { name: 'Plan' }).click();
  interface Node {
    name: string;
    children: Node[];
  }
  const walk = ({ name, children }: Node): string[] => [name, ...children.flatMap(walk)];
  return (JSON.parse(lines.join('')).segments as Node[]).flatMap(walk);
}

test('a plan is drawn as a tree of its steps, with figures once it has run', async ({
  page,
  app: _,
}) => {
  const statement = create();
  await run(page, `EXPLAIN ${statement}`);
  await expect(newest(page).getByRole('tab', { name: 'Plan' })).toHaveAttribute(
    'aria-selected',
    'true',
  );
  const steps = plan(page).getByRole('listitem');
  await expect(steps.first()).toBeVisible();
  const names = await named(page);
  expect(names.length).toBeGreaterThan(1);
  await expect(plan(page).locator('b')).toHaveText(names);
  // The second step is inside the first.
  await expect(steps.first().getByRole('listitem').first()).toBeVisible();
  await expect(plan(page).locator('.figure')).toHaveCount(0);

  await measured(page, statement);
  const figures = plan(page).locator('li .figures');
  await expect(figures).toHaveCount(names.length);
  for (const each of await figures.allTextContents()) {
    expect(each).toMatch(/^Rows \d+ Work \d+ Time \d+(\.\d+)? (ns|µs|ms|s) $/);
  }
  for (const at of [1, 2, 3]) {
    const { ends, over } = await column(page, at);
    expect([ends.length, over]).toEqual([1, 0]);
  }
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [['.plan b', '--text']]);
  }
});

test('a name and a value of a plan are text, however the server sends them', async ({
  page,
  app: { between },
}) => {
  const empty = await reach(page);
  for (const [ours, theirs, drawn] of [
    ['"name":"Projection"', `"name":"${inside(ALL)}"`, 'b'],
    ['"value":"false"', `"value":"${inside(ALL)}"`, '.arg'],
  ] as const) {
    between.alter(ours, theirs);
    await run(page, 'EXPLAIN MATCH (n:A) RETURN n');
    await expect(
      plan(page)
        .locator(drawn)
        .filter({ hasText: shown(ALL) }),
    ).toHaveCount(1);
    expect(await reach(page)).toEqual(empty);
  }
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, [['.plan .arg', '--text-2']]);
  }
});

test('a long plan with long figures scrolls in its box, by keys too, and not the page', async ({
  page,
  app: { between },
}) => {
  // Sixty steps of the server's shape, put before its own: no statement makes so many for certain.
  const step =
    '{"id":0,"name":"Planted","args":[],"children":[],"profile":{"rows":1,"work":1,"time_coarse":"1"}}';
  const long =
    '{"id":0,"name":"Long","args":[],"children":[],"profile":{"rows":18446744073709551615,"work":9007199254740993,"time_coarse":"18446744073709551617"}}';
  between.alter('"segments":[', `"segments":[${long},${`${step},`.repeat(60)}`);
  await measured(page, create());
  await expect(plan(page).locator('b').first()).toHaveText('Long');
  for (const at of [1, 2, 3]) {
    const { ends, over } = await column(page, at);
    expect([ends.length, over]).toEqual([1, 0]);
  }
  // The hidden names of the steps far down stretch nothing outside the box.
  expect(
    await page.evaluate(() => {
      const { scrollHeight, clientHeight } = document.documentElement;
      return scrollHeight - clientHeight;
    }),
  ).toBe(0);
  const box = plan(page);
  const hidden = () => box.evaluate((element) => element.scrollHeight - element.clientHeight);
  expect(await hidden()).toBeGreaterThan(0);
  await newest(page).getByRole('tab', { name: 'Plan' }).focus();
  await page.keyboard.press('Tab');
  await expect(box).toBeFocused();
  await expect(box).toHaveCSS('outline-color', await token(page, '--focus'));
  expect(await box.evaluate((element) => element.scrollTop)).toBe(0);
  await page.keyboard.press('End');
  const end = await hidden();
  await expect
    .poll(() => box.evaluate((element) => Math.ceil(element.scrollTop)))
    .toBeGreaterThanOrEqual(end);
});

test('a step’s name with a line break or a control in it is said with its escapes', async ({
  page,
  app: { between },
}) => {
  const step = `{"id":0,"name":"A\\nB\\u0001","args":[{"name":"k","value":"${'long '.repeat(300)}"}],"children":[]}`;
  between.alter('"segments":[', `"segments":[${step},`);
  await run(page, `EXPLAIN ${create()}`);
  const all = plan(page).getByRole('button', { name: 'Show all arguments of A\\u000AB\\u0001' });
  await expect(all).toHaveAttribute('aria-expanded', 'false');
  expect(await all.getAttribute('aria-label')).toBe('Show all arguments of A\\u000AB\\u0001');
});
