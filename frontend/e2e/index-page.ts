/**
 * The application on its Indexes page, with a database server behind it and, between the two, a
 * proxy that can lose a change or its answer and that says which changes came.
 */
import { randomUUID } from 'node:crypto';
import { expect, type Page } from '@playwright/test';
import { APP } from '../scripts/outputs.ts';
import { resendProxy } from './resend-proxy.ts';
import { withServer } from './served.ts';
import { staticServer } from './static-server.ts';

/** The longest a thing that is waited for may take on a busy machine before the case gives up. */
export const SEEN = { timeout: 60_000 };

type Network = Awaited<ReturnType<typeof resendProxy>>;

/** Every case ends with no policy violation and no error of the page's own. */
export const test = withServer.extend<{ network: Network }>({
  network: async ({ page, database }, use) => {
    const server = await staticServer(APP, database);
    const network = await resendProxy(server.origin);
    const errors: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    try {
      await page.goto(network.origin);
      await expect(page.locator('html[data-ready]')).toHaveCount(1, SEEN);
      await use(network);
      expect([server.violations, errors]).toEqual([[], []]);
    } finally {
      await network.close();
      await server.close();
    }
  },
});

/** The methods of the creates and drops that reached the proxy, those sent again included. */
export const methods = (network: Network) => network.changes.map(({ method }) => method);

/** A label that no other case of this database has. */
export const fresh = (first = 'L') => `${first}${randomUUID().replaceAll('-', '')}`;

/** What the database server itself lists of this label's index; nothing where it lists none. */
export async function listed(database: string, label: string): Promise<string | undefined> {
  const answer = await fetch(`${database}/indexes`);
  const { indexes } = (await answer.json()) as { indexes: { label: string; state: string }[] };
  return indexes.find((each) => each.label === label)?.state;
}

/** Makes an index on `:label(name)` by the server's own route, and waits until it is online. */
export async function make(database: string, label: string): Promise<void> {
  const answer = await fetch(`${database}/indexes`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ format_version: 3, label, property: 'name' }),
  });
  expect(answer.status).toBe(202);
  await expect.poll(() => listed(database, label), SEEN).toBe('online');
}

export async function openIndexes(page: Page): Promise<void> {
  await page.getByRole('button', { name: 'Admin', exact: true }).click();
  await page
    .getByRole('navigation', { name: 'Admin' })
    .getByRole('button', { name: 'Indexes' })
    .click();
  await expect(page.getByRole('heading', { level: 1, name: 'Indexes' })).toBeVisible();
}

/** From Admin to the console, by way of a drawer. */
export async function openConsole(page: Page): Promise<void> {
  await page.getByRole('button', { name: 'Saved', exact: true }).click();
  await page.getByRole('button', { name: 'Saved', exact: true }).click();
}

export const readOnly = (page: Page) => page.getByRole('switch', { name: 'Read-only' });
export const field = (page: Page, name: 'Label' | 'Property') =>
  page.getByRole('combobox', { name, exact: true });
export const createButton = (page: Page) =>
  page.getByRole('button', { name: /^Creat(e index|ing)/ });
export const row = (page: Page, label: string) =>
  page.getByRole('table').getByRole('row').filter({ hasText: label });
export const dropButton = (page: Page, label: string) =>
  page.getByRole('button', { name: `Drop index on ${label}, name`, exact: true });
export const dialog = (page: Page) => page.getByRole('dialog');
export const jobs = (page: Page) => page.getByRole('region', { name: 'Started from this page' });

export async function fill(page: Page, label: string, property = 'name'): Promise<void> {
  await field(page, 'Label').fill(label);
  await field(page, 'Property').fill(property);
  // The list of names closes, so that a press sends.
  await page.keyboard.press('Escape');
}

/** A key held down: its first press and the repeats that follow it. */
export async function hold(page: Page, key: string): Promise<void> {
  for (let times = 0; times < 4; times += 1) await page.keyboard.down(key);
  await page.keyboard.up(key);
}

/** Whether the page is as narrow as its window: nothing in it makes it scroll sideways. */
export const sideways = (page: Page) =>
  page.evaluate(() =>
    [document.documentElement, ...document.querySelectorAll('main')].some(
      (each) => each.scrollWidth > each.clientWidth,
    ),
  );
