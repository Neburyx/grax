/** The application's first load: its own files and one read of the schema, under the policy. */
import { expect, type Page, test } from '@playwright/test';
import { PRODUCT } from '../apps/browser/src/name.ts';
import { open, watch } from '../scripts/browser.ts';
import { loadProblems } from '../scripts/load.ts';
import { APP } from '../scripts/outputs.ts';
import { closing } from './closing.ts';
import { editor, paste } from './editor-page.ts';
import { POLICY } from './served.ts';
import { staticServer } from './static-server.ts';

test('the application loads under the policy and names itself', async ({ page }) => {
  await closing(async ({ later }) => {
    const server = await staticServer(APP);
    later(() => server.close());
    const { load, settled } = await watch(page.context(), server.origin);
    const answer = await open(page, server.origin, load.errors);
    expect(answer?.headers()['content-security-policy']).toBe(POLICY);
    await expect(page).toHaveTitle(PRODUCT);
    const main = page.getByRole('navigation', { name: 'Main' });
    await expect(main.getByRole('img', { name: PRODUCT })).toBeVisible();
    await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
    // The rail's, the editor's Run and the statements to start from; no dialog until asked for.
    const rail = page.getByRole('navigation').getByRole('button');
    await expect(rail).toHaveText(['Schema', 'Saved', 'History', 'Admin', /^(Dark|Light)$/]);
    const editor = page.getByRole('region', { name: 'Editor' });
    await expect(editor.getByRole('button', { name: 'Run', exact: true })).toHaveCount(1);
    await expect(page.getByRole('region', { name: 'Results' }).getByRole('button')).toHaveText([
      /MATCH \(/,
      /MATCH \(/,
      /MATCH \(/,
    ]);
    await expect(page.getByRole('dialog')).toHaveCount(0);
    expect(loadProblems(server, await settled())).toEqual([]);
  });
});

const FAILED = 'The schema could not be loaded. Completion is off.';
const NAMES = { labels: [], relationship_types: [], property_keys: [] };

/**
 * The application with no database behind it: what the case says stands for each read of the schema
 * in turn, the last for those after it, and each statement is answered as a write. The reads are
 * counted.
 */
async function answered(
  page: Page,
  answers: { status: number; body: object }[],
  use: (reads: () => number) => Promise<void>,
) {
  const server = await staticServer(APP);
  try {
    let reads = 0;
    await page.route(`${server.origin}/schema`, (route) => {
      const { status, body } = answers[Math.min(reads, answers.length - 1)] ?? {
        status: 500,
        body: {},
      };
      reads += 1;
      return route.fulfill({ status, contentType: 'application/json', body: JSON.stringify(body) });
    });
    await page.route(`${server.origin}/query`, (route) => {
      const { format_version, query_handle: handle } = route.request().postDataJSON();
      const body = { format_version, handle, effective_deadline: null };
      return route.fulfill({
        contentType: 'application/json',
        body: JSON.stringify({ ...body, body: { kind: 'committed' } }),
      });
    });
    await page.goto(server.origin);
    await expect(page.locator('html[data-ready]')).toHaveCount(1);
    await use(() => reads);
    expect(server.violations).toEqual([]);
  } finally {
    await server.close();
  }
}

async function run(page: Page) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, 'CREATE ()');
  await page.getByRole('button', { name: 'Run', exact: true }).click();
}

test('a schema that cannot be read is said, and statements still run', async ({ page }) => {
  const good = { status: 200, body: { format_version: 3, ...NAMES } };
  await answered(page, [{ status: 503, body: {} }, good], async (reads) => {
    const notice = page.getByRole('region', { name: 'Editor' }).getByText(FAILED);
    await expect(notice).toBeVisible();
    // Time enough for a read that the page were to make by itself.
    await page.waitForTimeout(500);
    expect(reads()).toBe(1);
    await run(page);
    await expect(page.getByRole('article').getByRole('heading')).toHaveText('Saved, no details');
    // The write was followed by a second read, which this time answers.
    await expect.poll(reads).toBe(2);
    await expect(notice).toHaveCount(0);
  });
});

test('a schema of another wire version asks for a reload', async ({ page }) => {
  const later = { status: 200, body: { format_version: 4, ...NAMES } };
  await answered(page, [later], async (reads) => {
    await expect(page.getByRole('button', { name: 'Reload' })).toBeVisible();
    await page.waitForTimeout(500);
    expect(reads()).toBe(1);
    await expect(page.getByText(FAILED)).toHaveCount(0);
    await expect(page.getByRole('button', { name: 'Run', exact: true })).toHaveAttribute(
      'aria-disabled',
      'true',
    );
  });
});
