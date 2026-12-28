/**
 * A result's card while its run goes on and just after, with a stand-in for the database server
 * that sends rows when the case says.
 */
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test as base, expect, type Page } from '@playwright/test';
import { APP } from '../scripts/outputs.ts';
import { editor, paste } from './editor-page.ts';
import { staticServer } from './static-server.ts';

const line = (record: unknown) => `${JSON.stringify(record)}\n`;

/** Each statement is left open with a header of two columns and no row. */
async function standIn() {
  let send = (_values: unknown[]) => {};
  let end = () => {};
  const server = createServer(async (incoming, answer) => {
    const parts: Buffer[] = [];
    for await (const part of incoming) parts.push(part as Buffer);
    if (incoming.url !== '/query') {
      answer.writeHead(200, { 'content-type': 'application/json' });
      answer.end('{"format_version":3,"labels":[],"relationship_types":[],"property_keys":[]}');
      return;
    }
    const { query_handle: handle } = JSON.parse(Buffer.concat(parts).toString());
    let rows = 0;
    answer.writeHead(200, { 'content-type': 'application/x-ndjson' });
    answer.write(line({ kind: 'header', format_version: 3, columns: ['a', 'b'] }));
    send = (values) => {
      rows++;
      answer.write(line({ kind: 'row', values }));
    };
    end = () =>
      answer.end(
        line({
          kind: 'terminal',
          format_version: 3,
          handle,
          effective_deadline: null,
          body: { kind: 'clean', stats: { rows_returned: rows } },
        }),
      );
  });
  await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));
  return {
    origin: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    send: (first: string, times = 1) => {
      for (let n = 0; n < times; n++) send([first, 'b']);
    },
    end: () => end(),
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
}

/** The application, loaded, its clock the case's to stop; ends with no violation and no error. */
const test = base.extend<{ database: Awaited<ReturnType<typeof standIn>> }>({
  database: async ({ page }, use) => {
    const database = await standIn();
    const server = await staticServer(APP, database.origin);
    try {
      const errors: string[] = [];
      page.on('pageerror', (error) => errors.push(error.message));
      await page.clock.install();
      await page.goto(server.origin);
      await expect(page.locator('html[data-ready]')).toHaveCount(1);
      await use(database);
      expect([server.violations, errors]).toEqual([[], []]);
    } finally {
      database.close();
      await server.close();
    }
  },
});

const card = (page: Page) => page.getByRole('article').first();
const head = (page: Page) => card(page).locator('header');
const stop = (page: Page) => card(page).getByRole('button', { name: /^Stop result/ });

async function run(page: Page) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, 'RETURN 1');
  await page.getByRole('button', { name: 'Run', exact: true }).click();
  await expect(stop(page)).toBeVisible();
}

test('a press meant for Stop does nothing just after Stop has gone', async ({ page, database }) => {
  // Time stands still from here, but for what the case lets pass.
  await page.clock.pauseAt(Date.now() + 60_000);
  await run(page);
  database.send('x');
  await page.clock.runFor(300);
  database.end();
  const close = card(page).getByRole('button', { name: /^Close result/ });
  await expect(close).toBeVisible();
  await expect(head(page)).toHaveAttribute('aria-disabled', 'true');
  // By pointer and by both keys; Playwright holds a plain click back from what is so marked.
  await close.click({ force: true });
  await close.focus();
  await page.keyboard.press('Enter');
  await page.keyboard.press('Space');
  const fold = card(page).getByRole('button', { name: /^Fold result/ });
  await fold.click({ force: true });
  await expect(fold).toHaveAttribute('aria-expanded', 'true');
  await expect(page.getByRole('article')).toHaveCount(1);
  await page.clock.runFor(600);
  await expect(head(page)).not.toHaveAttribute('aria-disabled');
  await close.click();
  await expect(page.getByRole('article')).toHaveCount(0);
});

test('a run that is over at once takes a press at once', async ({ page, database }) => {
  await page.clock.pauseAt(Date.now() + 60_000);
  await run(page);
  database.end();
  const close = card(page).getByRole('button', { name: /^Close result/ });
  await expect(close).toBeVisible();
  await expect(head(page)).not.toHaveAttribute('aria-disabled');
  await close.click();
  await expect(page.getByRole('article')).toHaveCount(0);
});

test('columns are measured again as rows come, but not under a reader', async ({
  page,
  database,
}) => {
  await run(page);
  const table = card(page).getByRole('grid');
  const rows = (count: number) => expect(table).toHaveAttribute('aria-rowcount', `${count + 1}`);
  const width = () =>
    table
      .locator('col')
      .nth(1)
      .evaluate((col) => Number.parseFloat((col as HTMLElement).style.width));
  database.send('x');
  await rows(1);
  const narrow = await width();
  // The first `td` is the spacer above the rows.
  const cell = table.locator('td[data-row]').first();

  // With the focus in it.
  await cell.focus();
  database.send('x'.repeat(30), 2);
  await rows(3);
  expect(await width()).toBe(narrow);
  // With the details of a cell open, the focus elsewhere.
  await cell.click();
  await editor(page).click();
  database.send('x');
  await rows(4);
  expect(await width()).toBe(narrow);
  await card(page)
    .getByRole('button', { name: /^Close/ })
    .last()
    .click();

  await editor(page).click();
  database.send('x');
  await rows(5);
  await expect.poll(width).toBeGreaterThan(narrow);
  const second = await width();
  // And once more when all the rows that it is measured by have come.
  database.send('x'.repeat(40), 45);
  await rows(50);
  await expect.poll(width).toBeGreaterThan(second);
  database.end();
});
