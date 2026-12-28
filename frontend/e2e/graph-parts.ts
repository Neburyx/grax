/**
 * The application with a stand-in for the database server, and what the tests of the parts around a
 * drawing do on it. A node is chosen by the keyboard, so that no case needs to know where it is.
 */
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { expect, type Locator, type Page, test } from '@playwright/test';
import { open, watch } from '../scripts/browser.ts';
import { APP } from '../scripts/outputs.ts';
import { editor, paste } from './editor-page.ts';
import { staticServer } from './static-server.ts';

const DB = '00000000000000000000000000001234';
const node = (id: string, label: string, props: Record<string, unknown>) => ({
  $grax: 'node',
  v: { db: DB, id, labels: [label], props },
});
const edge = (id: string, src: string, dst: string) => ({
  $grax: 'edge',
  v: { db: DB, id, type: 'KNOWS', src, dst, props: { since: 'long-ago' } },
});

/** Text that would be markup, or turn what follows it around, were it not only text. */
export const HOSTILE = '<img src=x onerror=alert(1)>\u202e';
export const LONG = `secret-${'x'.repeat(5_000)}-end`;

/** The rows of each statement a case may run; one column. */
const RESULTS: Record<string, unknown[]> = {
  /**
   * Ada knows Bob and a leaf, which hangs on Ada alone; Bob knows a city. In the order of the
   * nodes: Ada, Bob, the city, the leaf.
   */
  people: [
    [
      node('1', 'Person', { name: 'Ada', town: 'private-town' }),
      node('2', 'Person', { name: 'Bob' }),
      node('3', 'City', { name: 'Oslo' }),
      node('4', 'Person', { name: 'Leaf' }),
    ],
    [edge('11', '1', '2'), edge('12', '1', '4'), edge('13', '2', '3')],
  ],
  hostile: [node('1', HOSTILE, { name: HOSTILE, [HOSTILE]: LONG })],
};

async function standIn() {
  const server = createServer(async (incoming, answer) => {
    const parts: Buffer[] = [];
    for await (const part of incoming) parts.push(part as Buffer);
    if (incoming.url !== '/query') {
      answer.writeHead(200, { 'content-type': 'application/json' });
      answer.end('{"format_version":3,"labels":[],"relationship_types":[],"property_keys":[]}');
      return;
    }
    const { statement, query_handle: handle } = JSON.parse(Buffer.concat(parts).toString());
    const rows = RESULTS[statement] ?? [];
    const line = (record: unknown) => `${JSON.stringify(record)}\n`;
    answer.writeHead(200, { 'content-type': 'application/x-ndjson' });
    answer.write(line({ kind: 'header', format_version: 3, columns: ['n'] }));
    for (const row of rows) answer.write(line({ kind: 'row', values: [row] }));
    answer.end(
      line({
        kind: 'terminal',
        format_version: 3,
        handle,
        effective_deadline: null,
        body: { kind: 'clean', stats: { rows_returned: rows.length } },
      }),
    );
  });
  await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));
  return {
    origin: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
}

/** The application, loaded; every case ends with no violation and no error. */
export const app = test.extend<{ app: undefined }>({
  app: [
    async ({ page }, use) => {
      const database = await standIn();
      const server = await staticServer(APP, database.origin);
      try {
        const { load, settled } = await watch(page.context(), server.origin);
        await open(page, server.origin, load.errors);
        await use(undefined);
        await settled();
        expect([server.violations, load.errors]).toEqual([[], []]);
      } finally {
        database.close();
        await server.close();
      }
    },
    { auto: true },
  ],
});

/** Wide enough for a card to have its panel open, and too narrow for that. */
export const WIDE = { width: 1400, height: 900 };
export const NARROW = { width: 800, height: 900 };

export const card = (page: Page, id = 1) =>
  page.getByRole('article', { name: new RegExp(`^Result ${id},`) });
export const stage = (card: Locator) => card.getByRole('img', { name: /^Graph of/ });
export const panel = (card: Locator) => card.getByRole('complementary', { name: /^Details/ });
export const heading = (card: Locator) => panel(card).getByRole('heading', { level: 3 });

/** Runs one of the statements, and waits until its drawing is there and holds still. */
export async function draw(page: Page, statement = 'people', id = 1) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
  await expect(stage(card(page, id))).toBeVisible();
  await expect(card(page, id).locator('.graph-says')).toHaveCount(0);
  return card(page, id);
}

/** Chooses the node that is `steps` presses on from the one chosen now. */
export async function choose(card: Locator, steps = 1) {
  for (let at = 0; at < steps; at++) await stage(card).press('Enter');
}
