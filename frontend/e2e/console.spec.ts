/** The application with a database server behind it: a statement is run, and its end is said. */
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { encodeQueryHandle, encodeRequest } from '@grax/wire';
import { expect, type Page } from '@playwright/test';
import { APP, OUTPUT } from '../scripts/outputs.ts';
import { editor, paste, readable } from './editor-page.ts';
import { withServer } from './served.ts';
import { staticServer } from './static-server.ts';

/**
 * Stands before the database server. It passes every answer on, unless told to hold them until
 * `release`, or to break one off after the server has given it whole.
 */
async function relay(database: string) {
  let how: 'pass' | 'hold' | 'break' = 'pass';
  const held: (() => void)[] = [];
  const server = createServer(async (incoming, answer) => {
    const parts: Buffer[] = [];
    for await (const part of incoming) parts.push(part as Buffer);
    const from = await fetch(`${database}${incoming.url}`, {
      method: incoming.method ?? 'GET',
      headers: { 'content-type': incoming.headers['content-type'] ?? 'application/json' },
      ...(incoming.method === 'POST' && { body: Buffer.concat(parts) }),
    });
    const body = Buffer.from(await from.arrayBuffer());
    const headers = { 'content-type': from.headers.get('content-type') ?? '' };
    if (how === 'break') {
      // Begun, so that the browser does not send it again by itself, and never finished.
      answer.writeHead(from.status, headers).write(body.subarray(0, 1), () => answer.destroy());
      return;
    }
    const pass = () => answer.writeHead(from.status, headers).end(body);
    if (how === 'hold') held.push(pass);
    else pass();
  });
  await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));
  return {
    origin: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    set: (next: typeof how) => {
      how = next;
    },
    held: () => held.length,
    release: () => {
      for (const pass of held.splice(0)) pass();
    },
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
}

interface Console {
  between: Awaited<ReturnType<typeof relay>>;
  /** The bodies of the statements the page has sent. */
  sent: { statement: string; mode: string; requested_deadline: unknown }[];
}

/** Every case ends with no policy violation and no error of the page's own. */
const test = withServer.extend<{ app: Console }>({
  app: async ({ page, database }, use) => {
    const between = await relay(database);
    const server = await staticServer(APP, between.origin);
    const sent: Console['sent'] = [];
    const errors: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    page.context().on('request', (request) => {
      if (new URL(request.url()).pathname === '/query') sent.push(request.postDataJSON());
    });
    try {
      await page.goto(server.origin);
      await expect(page.locator('html[data-ready]')).toHaveCount(1);
      await use({ between, sent });
      expect([server.violations, errors]).toEqual([[], []]);
    } finally {
      between.close();
      await server.close();
    }
  },
});

/** Asks the database itself, past the page. */
async function ask(database: string, statement: string) {
  const answer = await fetch(`${database}/query`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: encodeRequest({
      queryHandle: encodeQueryHandle(randomBytes(16)),
      statement,
      mode: 'auto',
      params: undefined,
      requestedDeadline: null,
    }),
  });
  return answer.text();
}
/** A label of this case's own, and how many nodes the database holds under it. */
const label = () => `L${randomUUID().replaceAll('-', '')}`;
const stored = async (database: string, name: string) =>
  (await ask(database, `MATCH (n:${name}) RETURN n`)).split(`"${name}"`).length - 1;

const run = (page: Page) => page.getByRole('button', { name: 'Run', exact: true });
const cards = (page: Page) => page.getByRole('article');
const dialog = (page: Page) => page.getByRole('dialog', { name: 'Profile runs the statement' });
/** Puts the statement in the place of whatever the editor holds. */
async function write(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
}
/** The newest card, once it has ended so. */
async function ended(page: Page, mark: string, ...said: string[]) {
  const card = cards(page).first();
  await expect(card.getByRole('heading')).toHaveText(mark);
  await expect(card.locator('p')).toHaveText(said);
}

const NOT_SHOWN = 'Results are not shown yet in this build.';
const UNKNOWN =
  'This statement may or may not have changed data. Check the data before you run it again: a second run could write twice.';

test('a statement is sent as it is, outside read mode, and a write is saved', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  await write(page, `  CREATE (:${name})\r\n `);
  await run(page).click();
  await ended(page, 'Saved', NOT_SHOWN);
  expect(sent).toMatchObject([
    {
      statement: `  CREATE (:${name})\n `,
      mode: 'auto',
      requested_deadline: { timeout_ms: 20_000 },
    },
  ]);
  expect(await stored(database, name)).toBe(1);
});

test('a statement the server refuses is said with its message, and markup stays text', async ({
  page,
  app: { sent },
}) => {
  const statement = "MATCH ( '<img src=x onerror=alert(1)>\u202e'";
  await write(page, statement);
  await editor(page).press('ControlOrMeta+Enter');
  await expect(cards(page).getByRole('heading')).toHaveText('Failed');
  await expect(cards(page).locator('p')).toHaveText(/\(SYNTAX_ERROR\)$/);
  await expect(cards(page).locator('pre')).toHaveText(
    "MATCH ( '<img src=x onerror=alert(1)>\\u202E'",
  );
  await expect(page.locator('.feed img')).toHaveCount(0);
  expect(sent.map((each) => each.statement)).toEqual([statement]);
});

test('PROFILE is sent only after a yes, and EXPLAIN says that nothing ran', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  await write(page, `EXPLAIN CREATE (:${name})`);
  await run(page).click();
  await ended(page, 'Complete', 'Plan only, nothing ran.');
  const statement = `\n\u00a0profile CREATE (:${name})`;
  await write(page, statement);
  for (const decline of [
    () => dialog(page).getByRole('button', { name: 'Cancel' }).click(),
    () => page.keyboard.press('Escape'),
    // The focus is on Cancel.
    () => page.keyboard.press('Enter'),
  ]) {
    await editor(page).press('ControlOrMeta+Enter');
    await expect(dialog(page).getByRole('button', { name: 'Cancel' })).toBeFocused();
    await decline();
    await expect(dialog(page)).toHaveCount(0);
    await expect(editor(page)).toBeFocused();
  }
  // An `Enter` held from the dialog adds no line in the editor, which gets the focus back.
  await editor(page).press('ControlOrMeta+Enter');
  await expect(dialog(page).getByRole('button', { name: 'Cancel' })).toBeFocused();
  await page.keyboard.down('Enter');
  await expect(editor(page)).toBeFocused();
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(editor(page).locator('.cm-line')).toHaveCount(2);
  expect(sent).toHaveLength(1);
  expect(await stored(database, name)).toBe(0);
  await run(page).click();
  await dialog(page).getByRole('button', { name: 'Run and measure' }).dblclick();
  await ended(page, 'Complete', 'The statement ran; any changes it made were committed.');
  expect(sent.slice(1)).toMatchObject([{ statement, mode: 'auto' }]);
  expect(await stored(database, name)).toBe(1);
  // Opened from the button, the dialog gives the focus back to it.
  await run(page).click();
  await dialog(page).getByRole('button', { name: 'Cancel' }).click();
  await expect(run(page)).toBeFocused();
});

test('while a statement runs, no press sends another, and a held key or a double click only one', async ({
  page,
  database,
  app: { between, sent },
}) => {
  const name = label();
  between.set('hold');
  await write(page, `CREATE (:${name})`);
  await run(page).click();
  await ended(page, 'Running');
  await expect(run(page)).toHaveAttribute('aria-disabled', 'true');
  await expect(run(page)).toBeFocused();
  await expect(page.locator('#busy')).toContainText('A statement is running.');
  await run(page).click({ force: true });
  await page.keyboard.press('Enter');
  await page.keyboard.press('Space');
  await editor(page).press('ControlOrMeta+Enter');
  await expect.poll(between.held).toBe(1);
  expect(sent).toHaveLength(1);
  between.set('pass');
  between.release();
  await ended(page, 'Saved', NOT_SHOWN);
  await expect(run(page)).toHaveAttribute('aria-disabled', 'false');

  // A second click and a held key after the run has ended, which a quick one has by then.
  await run(page).dblclick({ delay: 300 });
  await expect(cards(page)).toHaveCount(2);
  await ended(page, 'Saved', NOT_SHOWN);
  await editor(page).focus();
  await page.keyboard.down('ControlOrMeta');
  await page.keyboard.down('Enter');
  await expect(cards(page)).toHaveCount(3);
  await ended(page, 'Saved', NOT_SHOWN);
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await page.keyboard.up('ControlOrMeta');
  // Counted at once: a press puts its card on the page before it returns.
  await expect(cards(page)).toHaveCount(3);
  await run(page).focus();
  await page.keyboard.down('Enter');
  await expect(cards(page)).toHaveCount(4);
  await ended(page, 'Saved', NOT_SHOWN);
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await ended(page, 'Saved', NOT_SHOWN);
  await expect(cards(page)).toHaveCount(4);
  expect(sent).toHaveLength(4);
  expect(await stored(database, name)).toBe(4);
});

test('an answer lost after the commit is an unknown outcome, sent once', async ({
  page,
  database,
  app: { between, sent },
}) => {
  const name = label();
  between.set('break');
  await write(page, `CREATE (:${name})`);
  await run(page).click();
  await ended(page, 'Outcome unknown', 'The connection to the server broke.', UNKNOWN);
  expect(sent).toHaveLength(1);
  expect(await stored(database, name)).toBe(1);
  // Nothing on the page offers to run it again.
  await expect(page.getByRole('button')).toHaveText(['Run']);
});

test('the console is pictured, and what it says can be read', async ({
  page,
  app: { between },
}) => {
  const folder = join(OUTPUT, 'screenshots');
  mkdirSync(folder, { recursive: true });
  const picture = async (name: string, texts: [string, string][]) => {
    for (const colorScheme of ['light', 'dark'] as const) {
      await page.emulateMedia({ colorScheme });
      await readable(page, texts);
      for (const width of [1440, 800]) {
        await page.setViewportSize({ width, height: 900 });
        await page.screenshot({
          path: join(folder, `console-${colorScheme}-${width}-${name}.png`),
        });
      }
    }
  };
  const said: [string, string][] = [
    ['.card h2', '--text'],
    ['.card p', '--text'],
    ['.card pre', '--text-2'],
    ['.top button.run', '--on-accent'],
  ];
  await picture('empty', [
    ['.empty p', '--text-2'],
    ['.top button.run', '--on-accent'],
  ]);
  between.set('hold');
  await write(page, "MATCH (p:Person {name: 'Ada'}) RETURN p");
  await run(page).click();
  await picture('running', [
    ['.card h2', '--text'],
    ['.top button.run', '--text-2'],
    ['#busy', '--text-2'],
  ]);
  between.set('pass');
  between.release();
  await ended(page, 'Complete', NOT_SHOWN);
  await write(page, `CREATE (:${label()})`);
  await run(page).click();
  await ended(page, 'Saved', NOT_SHOWN);
  await picture('saved', said);
  await write(page, 'MATCH (');
  await run(page).click();
  await expect(cards(page).first().getByRole('heading')).toHaveText('Failed');
  await picture('failed', said);
  between.set('break');
  await write(page, `CREATE (:${label()})`);
  await run(page).click();
  await ended(page, 'Outcome unknown', 'The connection to the server broke.', UNKNOWN);
  await picture('unknown', said);
  await write(page, 'PROFILE MATCH (n) RETURN n');
  await run(page).click();
  await picture('confirm', [
    ['dialog h2', '--text'],
    ['dialog p', '--text'],
    ['dialog button.run', '--on-accent'],
  ]);
});
