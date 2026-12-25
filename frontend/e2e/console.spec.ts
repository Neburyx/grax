/** The application with a database server behind it: statements are run and stopped, and their ends said. */
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { type Cell, decodeHealth, encodeQueryHandle, encodeRequest } from '@grax/wire';
import { expect, type Locator, type Page } from '@playwright/test';
import { APP, OUTPUT } from '../scripts/outputs.ts';
import { closing } from './closing.ts';
import { editor, lines, paste, readable, token } from './editor-page.ts';
import { holding } from './holding.ts';
import { OCCUPANTS, occupy } from './occupy.ts';
import { withServer } from './served.ts';
import { staticServer } from './static-server.ts';

/**
 * Stands before the database server. It passes every answer on, unless told to hold them until
 * `release`, or to break one off after the server has given it whole.
 */
async function relay(database: string) {
  /** `hold-until-cancel` holds as `hold` does, until the page asks for a cancel. */
  let how: 'pass' | 'hold' | 'hold-until-cancel' | 'break' = 'pass';
  const held: { pass: () => void; cut: () => void }[] = [];
  /** A text of every answer from now on, or of one path's, and what stands in its place. */
  let altered: { texts: [string, string]; path: string | undefined } | undefined;
  const server = createServer(async (incoming, answer) => {
    const parts: Buffer[] = [];
    for await (const part of incoming) parts.push(part as Buffer);
    if (how === 'hold-until-cancel' && incoming.url === '/query/cancel') {
      // At once, and here: the page gives the answer only so long after it has asked.
      how = 'pass';
      for (const { pass } of held.splice(0)) pass();
    }
    const from = await fetch(`${database}${incoming.url}`, {
      method: incoming.method ?? 'GET',
      headers: { 'content-type': incoming.headers['content-type'] ?? 'application/json' },
      ...(incoming.method === 'POST' && { body: Buffer.concat(parts) }),
    });
    const given = Buffer.from(await from.arrayBuffer());
    const changed =
      altered && (altered.path ?? incoming.url) === incoming.url ? altered : undefined;
    const body = changed ? Buffer.from(given.toString().replace(...changed.texts)) : given;
    const headers = { 'content-type': from.headers.get('content-type') ?? '' };
    // Begun, so that the browser does not send it again by itself, and never finished.
    const cut = () => {
      answer.writeHead(from.status, headers).write(body.subarray(0, 1), () => answer.destroy());
    };
    const pass = () => answer.writeHead(from.status, headers).end(body);
    if (how === 'break') cut();
    else if (how === 'pass') pass();
    else held.push({ pass, cut });
  });
  await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));
  return {
    origin: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    set: (next: typeof how) => {
      how = next;
    },
    alter: (from: string, to: string, path?: string) => {
      altered = { texts: [from, to], path };
    },
    held: () => held.length,
    release: () => {
      for (const { pass } of held.splice(0)) pass();
    },
    /** Breaks off what is held. */
    cut: () => {
      for (const { cut } of held.splice(0)) cut();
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
  /** And those of its requests to cancel one. */
  cancels: unknown[];
}

/** Every case ends with no policy violation and no error of the page's own. */
const test = withServer.extend<{ app: Console }>({
  app: async ({ page, database }, use) => {
    const between = await relay(database);
    const server = await staticServer(APP, between.origin);
    const sent: Console['sent'] = [];
    const cancels: unknown[] = [];
    const errors: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    page.context().on('request', (request) => {
      const { pathname } = new URL(request.url());
      if (pathname === '/query') sent.push(request.postDataJSON());
      if (pathname === '/query/cancel') cancels.push(request.postDataJSON());
    });
    try {
      await page.goto(server.origin);
      await expect(page.locator('html[data-ready]')).toHaveCount(1);
      await use({ between, sent, cancels });
      expect([server.violations, errors]).toEqual([[], []]);
    } finally {
      between.close();
      await server.close();
    }
  },
});

/** Asks the database itself, past the page. */
async function ask(database: string, statement: string, params?: Map<string, Cell>) {
  const answer = await fetch(`${database}/query`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: encodeRequest({
      queryHandle: encodeQueryHandle(randomBytes(16)),
      statement,
      mode: 'auto',
      params,
      requestedDeadline: null,
    }),
  });
  return answer.text();
}
/** A label of this case's own, and how many nodes the database holds under it. */
const label = () => `L${randomUUID().replaceAll('-', '')}`;
const stored = async (database: string, name: string) =>
  (await ask(database, `MATCH (n:${name}) RETURN n`)).split(`"${name}"`).length - 1;

/** So many nodes of a label: no one statement makes many, and a request holds only so many. */
async function fill(database: string, name: string, count: number) {
  for (let left = count; left > 0; left -= 2_000) {
    const nodes = Array(Math.min(left, 2_000)).fill(`(:${name})`);
    expect(await ask(database, `CREATE ${nodes}`)).toContain('"kind":"write"');
  }
}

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

/**
 * The newest card's mark in the colour of a token, and its sentences in a box of a tone, or in none.
 */
async function toned(page: Page, mark: string, box?: 'ok' | 'warn' | 'fail' | 'unk') {
  const card = cards(page).first();
  await expect(card.locator('h2 .end')).toHaveCSS('color', await token(page, mark));
  await expect(card.locator('h2 svg')).toHaveAttribute('aria-hidden', 'true');
  if (!box) return expect(card.locator('.box')).toHaveCount(0);
  await expect(card.locator('.box')).toHaveCSS(
    'background-color',
    await token(page, `--${box}-bg`),
  );
  const line = box === 'ok' ? '--ok' : `--${box}-line`;
  await expect(card.locator('.box')).toHaveCSS('border-left-color', await token(page, line));
}
/** The line under the newest card's table, scrolled to. */
async function stops(page: Page, tone: 'warn' | 'unk') {
  const card = cards(page).first();
  await card.locator('.grid').evaluate((box) => box.scrollTo(0, box.scrollHeight));
  const line = card.locator('.stops');
  await expect(line).toHaveText('Rows stop here');
  await expect(line).toBeInViewport();
  await expect(line).toHaveCSS('border-top-style', 'dashed');
  await expect(line).toHaveCSS('border-top-color', await token(page, `--${tone}-line`));
}

/** All that a card with nothing to fold may offer beside its view. */
const OFFERED = /^(Put in editor|Close|Download|Pin|Unpin|Turn on Read-only)$/;
const NONE = 'The statement completed with no rows to show.';
const UNKNOWN =
  'This statement may or may not have changed data. Check the data before you run it again: a second run could write twice.';
const GAVE_UP =
  'Stopped waiting for the answer. The page asked the server to cancel; the statement may still be running there.';
const CANCELLED = 'The server ended the answer because the statement was cancelled.';
const UNCHANGED = 'No nodes, relationships or properties were changed.';
const KEEPS =
  'Grax keeps at most 10,000 rows or 50 MiB of a result in this page. The page stopped receiving rows and requested cancellation. Add a LIMIT, or count and group in the statement.';
const FULL =
  'Three runs still take up the places for requests, the most this page allows. Wait, or stop a running one.';

const stop = (page: Page, result: number) =>
  page.getByRole('button', { name: `Stop result ${result}` });
const button = (page: Page, name: string) => page.getByRole('button', { name, exact: true });
/**
 * These cards, ended and with nothing to fold, offer no more than they may, and none of them
 * Read-only. Nothing on the page offers to run a statement again.
 */
async function offersNoRepeat(page: Page, count: number) {
  await expect(cards(page)).toHaveCount(count);
  for (const card of await cards(page).all()) {
    await expect(card.getByRole('button', { name: /^Put in editor/ })).toHaveCount(1);
    await expect(card.getByRole('button', { name: /^Close result/ })).toHaveCount(1);
    await expect(card.getByRole('button').filter({ hasNotText: OFFERED })).toHaveCount(0);
    await expect(card.getByRole('button', { name: /^Turn on Read-only/ })).toHaveCount(0);
  }
  await expect(button(page, 'Run')).toHaveCount(1);
  await expect(page.getByRole('button', { name: /again|retry|resend|repeat/i })).toHaveCount(0);
}

/** Folds the one result by the keyboard: what it says stays, its view goes, and comes back. */
async function folds(page: Page, mark: string, ...said: string[]) {
  const fold = button(page, 'Fold result 1');
  await expect(fold).toHaveAttribute('aria-expanded', 'true');
  // Held down, it folds once.
  await fold.focus();
  for (let again = 0; again < 4; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  const unfold = button(page, 'Unfold result 1');
  await expect(unfold).toBeFocused();
  await expect(unfold).toHaveAttribute('aria-expanded', 'false');
  await expect(json(page, 1)).toHaveCount(0);
  await ended(page, mark, ...said);
  await expect(cards(page).locator('.box')).toBeVisible();
  await expect(cards(page).locator('.count')).toBeVisible();
  await unfold.press('Space');
  await expect(json(page, 1)).toBeVisible();
}
/** The reads that wait for a place on the server. */
async function waiting(database: string) {
  const answer = await fetch(`${database}/health`, { signal: AbortSignal.timeout(2_000) });
  return Number(decodeHealth(await answer.text()).readQueueDepth);
}
/** In both themes, wide and narrow, once what it says can be read. */
async function picture(page: Page, name: string, texts: [string, string][]) {
  const folder = join(OUTPUT, 'screenshots');
  mkdirSync(folder, { recursive: true });
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, texts);
    for (const width of [1440, 800]) {
      await page.setViewportSize({ width, height: 900 });
      await page.screenshot({ path: join(folder, `console-${colorScheme}-${width}-${name}.png`) });
    }
  }
}

test('a statement is sent as it is, outside read mode, and a write is saved', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  await write(page, `  CREATE (:${name})\r\n `);
  await run(page).click();
  await ended(page, 'Saved', NONE);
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
  const statement = "MATCH ( \u202e '<img src=x onerror=alert(1)>\u202e'";
  await write(page, statement);
  await editor(page).press('ControlOrMeta+Enter');
  await expect(cards(page).getByRole('heading')).toHaveText('Failed');
  await expect(cards(page).locator('p')).toHaveText([/\(SYNTAX_ERROR\)$/, UNCHANGED]);
  await expect(cards(page).locator('pre')).toHaveText(
    "MATCH ( \\u202E '<img src=x onerror=alert(1)>\\u202E'",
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
  expect(sent.slice(1)).toMatchObject([
    { statement, mode: 'auto', requested_deadline: { timeout_ms: 20_000 } },
  ]);
  expect(await stored(database, name)).toBe(1);
  // Opened from the button, the dialog gives the focus back to it.
  await run(page).click();
  await dialog(page).getByRole('button', { name: 'Cancel' }).click();
  await expect(run(page)).toBeFocused();
});

test('a held key and a double click send one statement each', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  await write(page, `CREATE (:${name})`);
  await run(page).dblclick({ delay: 300 });
  await expect(cards(page)).toHaveCount(1);
  await editor(page).focus();
  await page.keyboard.down('ControlOrMeta');
  await page.keyboard.down('Enter');
  await expect(cards(page)).toHaveCount(2);
  await ended(page, 'Saved', NONE);
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await page.keyboard.up('ControlOrMeta');
  // Counted at once: a press puts its card on the page before it returns.
  await expect(cards(page)).toHaveCount(2);
  await run(page).focus();
  await page.keyboard.down('Enter');
  await expect(cards(page)).toHaveCount(3);
  await ended(page, 'Saved', NONE);
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await ended(page, 'Saved', NONE);
  await expect(cards(page)).toHaveCount(3);
  expect(sent).toHaveLength(3);
  expect(await stored(database, name)).toBe(3);
});

test('three run at once and no press sends a fourth; a stop that gets no end is unknown', async ({
  page,
  database,
  app: { between, sent, cancels },
}) => {
  const name = label();
  between.set('hold');
  await write(page, `CREATE (:${name})`);
  for (let n = 1; n <= 3; n++) {
    await run(page).click();
    await expect(cards(page)).toHaveCount(n);
  }
  await expect(run(page)).toHaveAttribute('aria-disabled', 'true');
  await expect(run(page)).toBeFocused();
  await expect(page.locator('#busy')).toHaveText(FULL);
  await run(page).click({ force: true });
  await page.keyboard.press('Enter');
  await page.keyboard.press('Space');
  await editor(page).press('ControlOrMeta+Enter');
  await expect.poll(between.held).toBe(3);
  await write(page, 'PROFILE MATCH (n) RETURN n');
  await editor(page).press('ControlOrMeta+Enter');
  await expect(dialog(page)).toHaveCount(0);
  await expect(cards(page)).toHaveCount(3);
  expect(sent).toHaveLength(3);

  // The relay holds the cancel's answer too, so the client gives up 2 s after the press.
  const newest = cards(page).first();
  // In one step: the client gives up 2 s after the first press, however slow the machine.
  await stop(page, 3).evaluate((button: HTMLButtonElement) => {
    button.focus();
    button.click();
    button.click();
  });
  await ended(page, 'Outcome unknown', GAVE_UP, UNKNOWN);
  // The button is gone, and its card has the focus that it had.
  await expect(stop(page, 3)).toHaveCount(0);
  await expect(newest).toBeFocused();
  // Its place is free once its cancel has been broken off.
  await expect(run(page)).toHaveAttribute('aria-disabled', 'false');
  await expect(page.locator('#busy')).toHaveText('');
  expect([sent.length, cancels.length]).toEqual([3, 1]);
  expect(await stored(database, name)).toBe(3);
  between.set('pass');
  between.release();
  for (const card of [cards(page).nth(1), cards(page).nth(2)]) {
    await expect(card.getByRole('heading')).toHaveText('Saved');
  }
  // Ended, every card has its own buttons, and none a Stop.
  await offersNoRepeat(page, 3);
  await expect(page.getByRole('button', { name: /^Stop/ })).toHaveCount(0);
});

test('a statement that ends for all that Stop was pressed says how it ended', async ({
  page,
  app: { between, cancels },
}) => {
  between.set('hold-until-cancel');
  await write(page, `CREATE (:${label()})`);
  await run(page).click();
  await expect.poll(between.held).toBe(1);
  await stop(page, 1).click();
  await ended(page, 'Saved', NONE);
  expect(cancels).toHaveLength(1);
});

/** With every place for a read taken, a read waits, and there the server can cancel it. */
test('a statement that the server cancels is stopped, and said to have changed nothing', async ({
  page,
  database,
  app: { sent, cancels },
}) => {
  await closing(async (own) => {
    const held = occupy(own, database, AbortSignal.timeout(20_000));
    expect(await held.statuses).toEqual(Array(OCCUPANTS).fill(200));
    await write(page, 'MATCH (n) RETURN n');
    await run(page).click();
    await expect.poll(() => waiting(database)).toBe(1);
    await stop(page, 1).click();
    await ended(page, 'Stopped', CANCELLED, UNCHANGED);
  });
  expect([sent.length, cancels.length]).toEqual([1, 1]);
  await toned(page, '--warn', 'warn');
  await expect(cards(page).locator('.stops')).toHaveCount(0);
  await picture(page, 'stopped', [
    ['.card h2', '--text'],
    ['.card p', '--text'],
  ]);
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
  await offersNoRepeat(page, 1);
});

/** The JSON of a result, and its lines that are in the page. */
const json = (page: Page, result: number) =>
  page.getByRole('region', { name: `Result ${result} as JSON` });
const grid = (page: Page, result: number) =>
  page.getByRole('region', { name: `Result ${result} as a table` });
/** The rows of a result's table that are in the page. */
const rows = (page: Page, result: number) => grid(page, result).locator('tbody tr[aria-rowindex]');
const tab = (page: Page, result: number, name: 'Table' | 'JSON') =>
  page.getByRole('tablist', { name: `View of result ${result}` }).getByRole('tab', { name });
/** How tall each row in the page is. */
const heights = (page: Page, result: number) =>
  rows(page, result).evaluateAll((found) => [
    ...new Set(found.map((row) => row.getBoundingClientRect().height)),
  ]);

test('the rows a write returns are shown as the wire spells them, and as text only', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  // Bytes, a map with a key of the wire's own, and keys that look like markup: only a parameter
  // can bring them in.
  const hostile = new Map<string, Cell>([
    ['$grax', 'x'],
    ['<img src=y>', { type: 'int', value: 1 }],
  ]);
  const seeded = await ask(
    database,
    `CREATE (:${name}S {b: $b, m: $m})`,
    new Map<string, Cell>([
      ['b', { type: 'bytes', value: new Uint8Array([0, 255]) }],
      ['m', { type: 'map', entries: hostile }],
    ]),
  );
  expect(seeded).toContain('"kind":"write"');
  await write(page, `MATCH (n:${name}S) SET n.seen = true RETURN n.b, n.m`);
  await run(page).click();
  await ended(page, 'Saved');
  await tab(page, 1, 'JSON').click();
  await expect(json(page, 1).locator('.line')).toHaveText([
    '{"columns":["n.b","n.m"],"rows":[',
    '[{"$grax":"bytes","v":"AP8="},{"$grax":"map","v":{"$grax":"x","<img src=y>":1}}]',
    ']}',
  ]);

  const text = '<img src=x onerror=alert(1)>\u202e';
  await write(
    page,
    `CREATE (a:${name} {v: 9223372036854775807})-[r:T]->(b:${name}) RETURN a, r, 1.0, -0.0, '${text}'`,
  );
  await run(page).click();
  await ended(page, 'Saved');
  await tab(page, 2, 'JSON').click();
  const row = json(page, 2).locator('.line').nth(1);
  await expect(row).toContainText('"props":{"v":{"$grax":"int","v":"9223372036854775807"}}');
  await expect(row).toContainText('{"$grax":"edge","v":{"db":"');
  await expect(row).toContainText(
    `,1.0,{"$grax":"f64","v":"-0"},"<img src=x onerror=alert(1)>\\u202E"]`,
  );
  await expect(row.locator('.escaped')).toHaveText('\\u202E');
  await expect(page.locator('.feed img')).toHaveCount(0);
  expect(sent).toHaveLength(2);
  await picture(page, 'values', [
    ['.line', '--text'],
    ['.line .escaped', '--tok-mark'],
  ]);
});

test('each kind of value has its cell in the table, which the tabs exchange for its JSON', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  const float = (text: string): Cell => ({ type: 'float', text });
  // What no statement spells comes in by parameter.
  const given = new Map<string, Cell>([
    ['b', { type: 'bytes', value: new Uint8Array([0, 255]) }],
    ['m', { type: 'map', entries: new Map<string, Cell>([['a b', { type: 'int', value: 1 }]]) }],
    ['nan', float('nan')],
    ['inf', float('inf')],
    ['low', float('-inf')],
    ['zero', float('-0')],
  ]);
  const kept = [...given.keys()];
  const seeded = await ask(
    database,
    `CREATE (:${name}S {${kept.map((key) => `${key}: $${key}`).join(', ')}})`,
    given,
  );
  expect(seeded).toContain('"kind":"write"');
  await write(page, `MATCH (s:${name}S) SET s.seen = 1 RETURN ${kept.map((key) => `s.${key}`)}`);
  await run(page).click();
  await ended(page, 'Saved');
  await expect(rows(page, 1).locator('td')).toHaveText([
    'bytes AP8=',
    '{"a b": 1}',
    'NaN',
    'Infinity',
    '-Infinity',
    '-0.0',
  ]);
  // And in the JSON view, as the wire tags what no number spells.
  await tab(page, 1, 'JSON').click();
  const tagged = (text: string) => `{"$grax":"f64","v":"${text}"}`;
  await expect(json(page, 1).locator('.line').nth(1)).toContainText(
    ['nan', 'inf', '-inf', '-0'].map(tagged).join(','),
  );
  await tab(page, 1, 'Table').click();

  const markup = '<img src=x onerror=alert(1)>\u202e';
  const long = `${'\u05d0\u{1f600}e\u0301\u0301\u0301'.repeat(400)}`;
  await write(
    page,
    `CREATE (a:${name} {v: 9223372036854775807})-[r:T]->(b:${name}) RETURN a, r, 1.0, null, true, '', '1', 'x  y', 'p\\nq', [-0.0, 'x'], '${markup}', '${long}'`,
  );
  await run(page).click();
  await ended(page, 'Saved');
  const cells = rows(page, 2).locator('td .cell');
  await expect(cells).toHaveText([
    new RegExp(`^\\(\\d+:${name} \\{v: 9223372036854775807\\}\\)$`),
    /^\[\d+:T \d+ → \d+\]$/,
    '1.0',
    'null',
    'true',
    '""',
    '"1"',
    'x  y',
    '"p\\nq"',
    '[-0.0, "x"]',
    '<img src=x onerror=alert(1)>\\u202E',
    /… [\d,]+ more characters$/,
  ]);
  // Both spaces are drawn, and no row is taller for what is in it.
  await expect(cells.nth(7)).toHaveCSS('white-space', 'pre');
  expect(await heights(page, 2)).toEqual([30]);
  await expect(cells.nth(10).locator('.escaped')).toHaveText('\\u202E');
  await expect(page.locator('.feed img')).toHaveCount(0);
  await picture(page, 'table', [
    ['[role="tab"]', '--text'],
    ['.grid thead th .cell', '--text'],
    ['.grid td .cell', '--text'],
  ]);

  // The far end of both, for the pictures.
  for (const n of [1, 2]) await grid(page, n).evaluate((box) => box.scrollTo(box.scrollWidth, 0));
  await picture(page, 'table-end', [['.grid td .cell', '--text']]);

  // The tabs by keyboard: one stop for Tab, the arrows between them.
  const [table, lines] = [tab(page, 2, 'Table'), tab(page, 2, 'JSON')];
  await expect(table).toHaveAttribute('aria-selected', 'true');
  await table.focus();
  await page.keyboard.press('Shift+ArrowRight');
  await expect(table).toHaveAttribute('aria-selected', 'true');
  await page.keyboard.press('ArrowRight');
  await expect(lines).toBeFocused();
  await expect(lines).toHaveAttribute('aria-selected', 'true');
  await expect(grid(page, 2)).toHaveCount(0);
  await expect(json(page, 2).locator('.line').nth(1)).toContainText(
    ',1.0,null,true,"","1","x  y","p\\nq",[{"$grax":"f64","v":"-0"},"x"],',
  );
  await page.keyboard.press('Tab');
  await expect(json(page, 2)).toBeFocused();
  // The view a result was left in is the one it is unfolded to.
  await button(page, 'Fold result 2').click();
  await expect(lines).toHaveCount(0);
  await button(page, 'Unfold result 2').click();
  await expect(json(page, 2)).toBeVisible();
  await lines.focus();
  await page.keyboard.press('ArrowLeft');
  await expect(table).toBeFocused();
  await expect(grid(page, 2)).toBeVisible();
  // The other result has its own.
  await expect(grid(page, 1)).toBeVisible();
  expect(sent).toHaveLength(2);
});

test('columns are shown a hundred at a time, and the rows stay where they were', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  await fill(database, name, 50);
  const columns = Array.from({ length: 250 }, (_, n) => `${n} AS c${n}`);
  await write(page, `MATCH (n:${name}) SET n.seen = 1 RETURN ${columns.join(', ')}`);
  await run(page).click();
  await ended(page, 'Saved');
  const box = grid(page, 1);
  const [previous, next] = ['Previous', 'Next'].map((way) =>
    button(page, `${way} columns of result 1`),
  ) as [Locator, Locator];
  /** The page from `first` to `last`: its label, its names and the cells of one row. */
  const shows = async (first: number, last: number) => {
    // A status, which a screen reader reads out when it changes.
    const status = cards(page).getByRole('status').filter({ hasText: 'Columns' });
    await expect(status).toHaveText(`Columns ${first}–${last} of 250`);
    const across = Array.from({ length: last - first + 1 }, (_, n) => `${first - 1 + n}`);
    await expect(box.locator('thead th')).toHaveText(['Row', ...across.map((n) => `c${n}`)]);
    await expect(rows(page, 1).first().locator('td')).toHaveText(across);
    await expect(rows(page, 1).first().locator('td').first()).toHaveAttribute(
      'aria-colindex',
      `${first + 1}`,
    );
  };
  const scrolled = () => box.evaluate((element) => [element.scrollLeft, element.scrollTop]);
  /** The row numbers stand at the box's left edge, and the names over what is scrolled under them. */
  const held = async () => {
    const edge = (await box.boundingBox())?.x ?? Number.NaN;
    const number = await rows(page, 1).nth(12).locator('th').boundingBox();
    expect(Math.abs((number?.x ?? Number.NaN) - edge)).toBeLessThan(2);
    const corner = await box.evaluate((element) => {
      const { left, top } = element.getBoundingClientRect();
      return document.elementFromPoint(left + 20, top + 15)?.closest('thead th')?.textContent;
    });
    expect(corner).toBe('Row');
    // What is scrolled under a row number does not show through it.
    await expect(rows(page, 1).nth(12).locator('th')).not.toHaveCSS(
      'background-color',
      'rgba(0, 0, 0, 0)',
    );
  };

  await shows(1, 100);
  await expect(box.locator('table')).toHaveAttribute('aria-colcount', '251');
  await expect(previous).toHaveAttribute('aria-disabled', 'true');
  await expect(next).toHaveAttribute('aria-disabled', 'false');
  await box.evaluate((element) => element.scrollTo(5_000, 600));
  await expect(rows(page, 1).first()).toHaveAttribute('aria-rowindex', '10');
  await held();
  await picture(page, 'columns-sideways', [
    ['.grid tbody th .cell', '--text-2'],
    ['.grid td .cell', '--text'],
  ]);
  // By the keyboard, to the last page and no further.
  await box.evaluate((element) => element.scrollTo(5_000, 600));
  await next.focus();
  await page.keyboard.press('Enter');
  await shows(101, 200);
  expect(await scrolled()).toEqual([0, 600]);
  await page.keyboard.press('Enter');
  await shows(201, 250);
  await expect(next).toHaveAttribute('aria-disabled', 'true');
  await expect(next).toBeFocused();
  await page.keyboard.press('Enter');
  await shows(201, 250);
  expect(await scrolled()).toEqual([0, 600]);
  expect(await heights(page, 1)).toEqual([30]);
  // The last column, by the keys that scroll the box.
  await box.focus();
  for (let n = 0; n < 250; n++) await page.keyboard.press('ArrowRight');
  await expect(box.locator('thead th').last()).toBeInViewport();
  await held();
  await picture(page, 'columns', [
    ['.columns', '--text-2'],
    ['.pager button[aria-disabled="false"]', '--text'],
    ['.grid td .cell', '--text'],
  ]);
  // The page is the result's: a change of tab and a fold keep it.
  await tab(page, 1, 'JSON').click();
  await tab(page, 1, 'Table').click();
  await shows(201, 250);
  await button(page, 'Fold result 1').click();
  await button(page, 'Unfold result 1').click();
  await shows(201, 250);
  await previous.click();
  await shows(101, 200);
  await previous.click();
  await shows(1, 100);
  await expect(previous).toHaveAttribute('aria-disabled', 'true');
  expect(sent).toHaveLength(1);
});

const details = (page: Page, result: number) =>
  page.getByRole('region', { name: `Details of result ${result}` });
const cell = (page: Page, result: number, n: number) => rows(page, result).locator('td').nth(n);

test('a value longer than a cell draws is read whole, a part at a time', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  const long = `${'x'.repeat(100_000)}${'y'.repeat(100_000)}${'z'.repeat(50_000)}END`;
  await ask(database, `CREATE (:${name} {v: $v})`, new Map([['v', long]]));
  await write(page, `MATCH (n:${name}) SET n.seen = 1 RETURN n.v`);
  await run(page).click();
  await ended(page, 'Saved');
  await cell(page, 1, 0).click();
  const view = details(page, 1);
  const close = view.getByRole('button', { name: 'Close details' });
  await expect(close).toBeFocused();
  await expect(view.getByRole('heading')).toHaveText('Row 1, n.v');
  const text = () => view.locator('pre').textContent();
  const [previous, next] = ['Previous part', 'Next part'].map((part) => button(page, part));
  await expect(view.locator('.count')).toHaveText('Part 1 of 3');
  expect(await text()).toBe(long.slice(0, 100_000));
  // The next part begins at its top, however far down the last was read.
  const toEnd = () => view.locator('pre').evaluate((pre) => pre.scrollTo(0, pre.scrollHeight));
  await toEnd();
  await next?.press('Enter');
  expect(await view.locator('pre').evaluate((pre) => pre.scrollTop)).toBe(0);
  expect(await text()).toBe(long.slice(100_000, 200_000));
  await next?.press('Enter');
  await next?.press('Enter');
  await expect(view.locator('.count')).toHaveText('Part 3 of 3');
  await expect(next as Locator).toHaveAttribute('aria-disabled', 'true');
  expect(await text()).toBe(long.slice(200_000));
  // It wraps: the last character is reached by scrolling down alone.
  expect(await view.locator('pre').evaluate((pre) => pre.scrollWidth - pre.clientWidth)).toBe(0);
  await picture(page, 'details', [
    ['.details h3', '--text'],
    ['.details pre', '--text'],
    ['.details .count', '--text-2'],
  ]);
  await previous?.press('Enter');
  await expect(view.locator('.count')).toHaveText('Part 2 of 3');
  await page.keyboard.press('Escape');
  await expect(view).toHaveCount(0);
  await expect(cell(page, 1, 0)).toBeFocused();
  // By the keyboard, held: it opens once, and does not close what it opened.
  for (let again = 0; again < 3; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(close).toBeFocused();
  // Asked for again from its cell, it takes the focus.
  await cell(page, 1, 0).focus();
  await page.keyboard.press('Enter');
  await expect(close).toBeFocused();
  // Closed by its button.
  await expect(view.locator('.count')).toHaveText('Part 1 of 3');
  await close.click();
  await expect(cell(page, 1, 0)).toBeFocused();
  // A fold closes it.
  await page.keyboard.press('Enter');
  await button(page, 'Fold result 1').click();
  await button(page, 'Unfold result 1').click();
  await expect(grid(page, 1)).toBeVisible();
  await expect(view).toHaveCount(0);
  expect(sent).toHaveLength(1);
});

test('a plan line that is cut is read whole in the same view', async ({ page, app: { sent } }) => {
  await write(page, `EXPLAIN CREATE (:${label()} {v: '${'x'.repeat(12_000)}END'})`);
  await run(page).click();
  await ended(page, 'Complete', 'Plan only, nothing ran.');
  const lines = json(page, 1).locator('.line');
  const whole = json(page, 1)
    .getByRole('button', { name: /^Whole line/ })
    .first();
  await expect(whole).toBeVisible();
  await expect(json(page, 1)).not.toContainText('END');
  expect((await lines.first().boundingBox())?.height).toBe(30);
  await whole.press('Enter');
  const view = details(page, 1);
  await expect(view.getByRole('heading')).toHaveText(/^Line \d+$/);
  await expect(view.locator('pre')).toContainText('xxxEND');
  await page.keyboard.press('Escape');
  await expect(whole).toBeFocused();
  await expect(view).toHaveCount(0);
  expect(sent).toHaveLength(1);
});

/** How far under the top of an element a character stands. */
const below = (element: Locator, mark: string) =>
  element.evaluate((box, wanted) => {
    const texts = document.createTreeWalker(box, NodeFilter.SHOW_TEXT);
    for (let node = texts.nextNode(); node; node = texts.nextNode()) {
      const at = node.textContent?.indexOf(wanted) ?? -1;
      if (at < 0) continue;
      const range = document.createRange();
      range.setStart(node, at);
      range.setEnd(node, at + 1);
      return range.getBoundingClientRect().top - box.getBoundingClientRect().top;
    }
    return Number.NaN;
  }, mark);

test('long right-to-left strings inside other values are read from their beginning', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  // Its first letter is nowhere else in it.
  const long = `\u05e9${'\u05d0\u05d1 '.repeat(100)}\u05d0`;
  const seeded = await ask(
    database,
    `CREATE (:${name}S {v: $v, m: $m})-[:R {v: $v}]->(:${name}T)`,
    new Map<string, Cell>([
      ['v', long],
      ['m', { type: 'map', entries: new Map([['k', long]]) }],
    ]),
  );
  expect(seeded).toContain('"kind":"write"');
  await write(
    page,
    `MATCH (a:${name}S)-[r:R]->(b) SET a.seen = 1 RETURN [a.v], a.m, a, r, ['\u05d0\u05d1', 1, '\u05d2\u05d3']`,
  );
  await run(page).click();
  await ended(page, 'Saved');
  for (const n of [0, 1, 2, 3]) {
    await cell(page, 1, n).click();
    const pre = details(page, 1).locator('pre');
    await expect(pre).toContainText(long);
    const [first = 0] = await lefts(pre, ['\u05e9']);
    const box = await pre.boundingBox();
    expect(first).toBeGreaterThan(box?.x ?? Number.NaN);
    expect(first).toBeLessThan((box?.x ?? 0) + (box?.width ?? 0));
    // On the first line.
    expect(await below(pre, '\u05e9')).toBeLessThan(20);
  }
  // And each string is apart from the next, as in a line of JSON.
  await cell(page, 1, 4).click();
  const listed = details(page, 1).locator('pre');
  const [first = 0, between = 0, last = 0] = await lefts(listed, ['\u05d0', '1,', '\u05d2']);
  expect(first).toBeLessThan(between);
  expect(between).toBeLessThan(last);
  await cell(page, 1, 3).click();
  await picture(page, 'details-rtl', [['.details pre', '--text']]);
  expect(sent).toHaveLength(1);
});

test('the keys move among the cells, and reach the last row and column of a page', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  await fill(database, name, 50);
  const columns = Array.from({ length: 150 }, (_, n) => `${n} AS c${n}`);
  await write(page, `MATCH (n:${name}) SET n.seen = 1 RETURN ${columns.join(', ')}`);
  await run(page).click();
  await ended(page, 'Saved');
  const box = grid(page, 1);
  const stops = box.locator('td[tabindex="0"]');
  /** The row and column, from 1, of the cell that has the focus, which is the one Tab stops at. */
  const at = async (row: number, column: number) => {
    const focused = box.locator('td:focus');
    await expect(focused).toHaveAttribute('data-row', `${row - 1}`);
    await expect(focused).toHaveAttribute('data-column', `${column - 1}`);
    await expect(focused).toBeInViewport({ ratio: 0.9 });
    // Nothing stands over its middle, or over its left edge, where the row numbers would.
    const uncovered = await focused.evaluate((element) => {
      const { x, y, width, height } = element.getBoundingClientRect();
      return [x + 3, x + width / 2].map((across) =>
        element.contains(document.elementFromPoint(across, y + height / 2)),
      );
    });
    expect(uncovered).toEqual([true, true]);
    await expect(stops).toHaveCount(1);
    await expect(box).toHaveAttribute('tabindex', '-1');
  };
  await button(page, 'Next columns of result 1').focus();
  await page.keyboard.press('Tab');
  await at(1, 1);
  for (const [key, row, column] of [
    ['ArrowUp', 1, 1],
    ['ArrowLeft', 1, 1],
    ['ArrowDown', 2, 1],
    ['ArrowRight', 2, 2],
    ['End', 2, 100],
    ['ArrowRight', 2, 100],
    // Back one at a time, into what the row numbers stand over.
    ['ArrowLeft', 2, 99],
    ['ArrowLeft', 2, 98],
    ['ArrowLeft', 2, 97],
    ['Home', 2, 1],
    ['PageDown', 11, 1],
    ['PageUp', 2, 1],
    ['ControlOrMeta+End', 50, 1],
    ['End', 50, 100],
    ['ArrowDown', 50, 100],
    // Back past the names and the row numbers, which stand over the box's edges.
    ['ControlOrMeta+Home', 1, 100],
    ['Home', 1, 1],
  ] as const) {
    await page.keyboard.press(key);
    await at(row, column);
  }
  await page.keyboard.press('ControlOrMeta+End');
  await page.keyboard.press('End');
  // Scrolled away from, the box is the stop, until the cell is back.
  await box.evaluate((element) => element.scrollTo(0, 0));
  await expect(box).toHaveAttribute('tabindex', '0');
  await expect(stops).toHaveCount(0);
  await box.evaluate((element) => element.scrollTo(0, element.scrollHeight));
  await expect(stops).toHaveCount(1);
  // Another page of columns: the same place in it. The details go back to their own.
  await stops.focus();
  await page.keyboard.press('Enter');
  await button(page, 'Next columns of result 1').click();
  await expect(stops).toHaveAttribute('data-column', '100');
  await details(page, 1).getByRole('button', { name: 'Close details' }).click();
  await at(50, 100);
  await expect(cards(page).locator('.columns')).toHaveText('Columns 1–100 of 150');
  expect(sent).toHaveLength(1);
});

test('a scroll that takes the focused row out of the page leaves the focus on the table', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  await fill(database, name, 100);
  await write(page, `MATCH (n:${name}) SET n.seen = 1 RETURN 7`);
  await run(page).click();
  await ended(page, 'Saved');
  await rows(page, 1).first().locator('td').click();
  await details(page, 1).getByRole('button', { name: 'Close details' }).click();
  await expect(cell(page, 1, 0)).toBeFocused();
  // Keys that the grid leaves to the box, which scrolls by them.
  for (let n = 0; n < 6; n++) await page.keyboard.press('Space');
  await expect(rows(page, 1).first()).not.toHaveAttribute('aria-rowindex', '2');
  await expect(grid(page, 1)).toBeFocused();
  await expect(grid(page, 1)).toHaveAttribute('tabindex', '0');
  expect(sent).toHaveLength(1);
});

test('a scroll that takes the focused line out of the page leaves the focus on the lines', async ({
  page,
  app: { sent },
}) => {
  // A plan of many lines, one of the first of them cut.
  const hops = '-[]->()'.repeat(30);
  await write(page, `EXPLAIN MATCH (a)${hops} RETURN '${'x'.repeat(12_000)}' AS v`);
  await run(page).click();
  await ended(page, 'Complete', 'Plan only, nothing ran.');
  const box = json(page, 1);
  const whole = box.getByRole('button', { name: /^Whole line/ }).first();
  // Focused where it is, without a scroll of its own.
  await whole.focus();
  await expect(whole).toBeFocused();
  await page.keyboard.press('End');
  await expect(whole).toHaveCount(0);
  await expect(box).toBeFocused();
  expect(sent).toHaveLength(1);
});

test('a path, which the server does not yet make, is spelled in both views', async ({
  page,
  app: { between, sent },
}) => {
  // The answer is altered on its way: one string of it becomes a path.
  const path = `{"$grax":"path","v":{"db":"${'0'.repeat(32)}","nodes":["1","2"],"edges":["3"]}}`;
  between.alter('"PATH"', path);
  await write(page, `CREATE (:${label()}) RETURN 'PATH'`);
  await run(page).click();
  await ended(page, 'Saved');
  await expect(rows(page, 1).locator('td')).toHaveText(['path nodes 1, 2; relationships 3']);
  await tab(page, 1, 'JSON').click();
  await expect(json(page, 1).locator('.line').nth(1)).toHaveText(`[${path}]`);
  expect(sent).toHaveLength(1);
});

/** Where on the screen each of these characters stands. */
const lefts = (line: Locator, marks: string[]) =>
  line.evaluate((element, wanted) => {
    const texts = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
    const found = wanted.map(() => Number.NaN);
    for (let node = texts.nextNode(); node; node = texts.nextNode()) {
      for (const [n, mark] of wanted.entries()) {
        const at = node.textContent?.indexOf(mark) ?? -1;
        // Where it stands first: a line may hold it again further on.
        if (at < 0 || !Number.isNaN(found[n])) continue;
        const range = document.createRange();
        range.setStart(node, at);
        range.setEnd(node, at + 1);
        found[n] = range.getBoundingClientRect().left;
      }
    }
    return found;
  }, marks);

test('letters that read from the right move nothing of the values beside them', async ({
  page,
  app: { sent },
}) => {
  const [a, b] = ['\u05d0\u05d1', '\u05d2\u05d3'];
  await write(page, `CREATE (:${label()}) RETURN '${a}', 1, '${b}', ['${a}', 1, '${b}']`);
  await run(page).click();
  await ended(page, 'Saved');
  const cells = rows(page, 1).locator('td');
  await expect(cells).toHaveText([a ?? '', '1', b ?? '', `["${a}", 1, "${b}"]`]);
  // The two plain columns, from one to the next.
  const [one = 0] = await lefts(cells.nth(0), ['\u05d0']);
  const [two = 0] = await lefts(cells.nth(2), ['\u05d2']);
  expect(one).toBeLessThan(two);
  const listed = cells.nth(3);
  await tab(page, 1, 'JSON').click();
  const row = json(page, 1).locator('.line').nth(1);
  await expect(row).toHaveText(`["${a}",1,"${b}",["${a}",1,"${b}"]]`);
  // In the JSON row and in the card's statement, then in the table's list.
  const measure = async (drawn: Locator) => {
    const [first = 0, between = 0, last = 0] = await lefts(drawn, ['\u05d0', '1,', '\u05d2']);
    expect(first).toBeLessThan(between);
    expect(between).toBeLessThan(last);
  };
  await measure(row);
  await measure(cards(page).locator('pre'));
  await tab(page, 1, 'Table').click();
  await measure(listed);
  expect(sent).toHaveLength(1);
});

test('a long string that reads from the right is cut at its end, not at its beginning', async ({
  page,
  app: { sent },
}) => {
  // Its first letter is nowhere else in it. With a break in it, it is drawn in quotes.
  // Not ending in a space, so that the first of the two is drawn as it is.
  const long = `\u05e9${'\u05d0\u05d1 '.repeat(100)}\u05d0`;
  await write(page, `CREATE (:${label()}) RETURN '${long}', '${long}\\n'`);
  await run(page).click();
  await ended(page, 'Saved');
  const cells = rows(page, 1).locator('td .cell');
  await expect(cells).toHaveText([long, JSON.stringify(`${long}\n`)]);
  for (const cell of [cells.nth(0), cells.nth(1)]) {
    const [first = 0] = await lefts(cell, ['\u05e9']);
    const box = await cell.boundingBox();
    expect(first).toBeGreaterThan(box?.x ?? Number.NaN);
    expect(first).toBeLessThan((box?.x ?? 0) + (box?.width ?? 0));
  }
  expect(await heights(page, 1)).toEqual([30]);
  await picture(page, 'table-rtl', [['.grid td .cell', '--text']]);
  expect(sent).toHaveLength(1);
});

test('more rows than are kept are said, the last kept one is reached, and few are drawn', async ({
  page,
  database,
  app: { sent },
}) => {
  // Ten thousand rows are made, sent and counted.
  test.setTimeout(90_000);
  const name = label();
  await fill(database, name, 10_001);
  // A long name for the column, to make the statement one that the card cuts.
  const statement = `MATCH (n:${name}) SET n.seen = 1 RETURN 0 AS v${'x'.repeat(1_200)}`;
  await write(page, statement);
  await run(page).click();
  // Much is made and sent: the end is longer in coming than the other cases wait.
  await expect(cards(page).first().getByRole('heading')).toHaveText('Saved', { timeout: 60_000 });
  await ended(
    page,
    'Saved',
    'Only the first 10,000 rows are shown; 1 more is not.',
    'The write was saved.',
  );
  expect(sent.map((each) => each.statement)).toEqual([statement]);
  // The card draws the first 1,000 characters of the statement.
  await expect(cards(page).locator('pre .statement')).toHaveText(statement.slice(0, 1_000));
  await expect(cards(page).locator('pre .more')).toHaveText(
    `… ${(statement.length - 1_000).toLocaleString('en-US')} more characters`,
  );
  // Said under the statement's box, not at the end of what scrolls in it.
  await expect(cards(page).locator('pre .more')).toBeInViewport();
  // The table: its last row by the keyboard, few rows in the page, each 30px.
  const table = grid(page, 1);
  expect(await rows(page, 1).count()).toBeLessThan(40);
  await table.focus();
  await page.keyboard.press('End');
  await expect(rows(page, 1).last()).toHaveAttribute('aria-rowindex', '10001');
  await expect(rows(page, 1).last()).toBeInViewport();
  await expect(rows(page, 1).last()).toHaveText('100000');
  await expect(table.locator('thead th').last()).toBeInViewport();
  await expect(table.locator('table')).toHaveAttribute('aria-rowcount', '10001');
  expect(await rows(page, 1).count()).toBeLessThan(40);
  expect(await heights(page, 1)).toEqual([30]);
  // The header and 10,000 rows.
  expect(await table.locator('table').evaluate((element) => element.scrollHeight)).toBe(
    10_001 * 30,
  );
  // Saved, and yet not every row is here: the box and the line say so.
  await toned(page, '--ok', 'warn');
  await stops(page, 'warn');
  await picture(page, 'rows-table', [
    ['.stops', '--warn'],
    ['.grid thead th .cell', '--text'],
    ['.grid tbody th .cell', '--text-2'],
    ['.grid td .cell', '--text'],
  ]);
  await tab(page, 1, 'JSON').click();
  const box = json(page, 1);
  const lines = box.locator('.line');
  await expect(lines.first()).toContainText('{"columns":["vxxx');
  expect(await lines.count()).toBeLessThan(40);
  // By the keyboard.
  await box.focus();
  await page.keyboard.press('End');
  await expect(lines.last()).toHaveText(']}');
  await expect(lines.last()).toBeInViewport();
  await expect(lines.nth(-2)).toHaveText('[0]');
  expect(await lines.count()).toBeLessThan(40);
  // The header, 10,000 rows and the end, 30 px each.
  expect(await box.evaluate((element) => element.scrollHeight)).toBe(10_002 * 30);
  await picture(page, 'rows', [
    ['.line', '--text'],
    ['.more', '--text-2'],
    ['.card p', '--text'],
  ]);
});

const COMMITTED = 'The statement committed. The server could not return its result details.';
const SHOWN: [string, string][] = [
  ['.card h2', '--text'],
  ['.card p', '--text'],
];

test('a plan is shown as JSON, with its counters once it has run', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  // Markup, which the plan's arguments repeat.
  const create = `CREATE (:${name} {v: '<img src=x>\u202e'})`;
  await write(page, `EXPLAIN ${create}`);
  await run(page).click();
  await ended(page, 'Complete', 'Plan only, nothing ran.');
  await expect(json(page, 1).locator('.line').nth(1)).toContainText('<img src=x>');
  await expect(page.locator('.feed img')).toHaveCount(0);
  const explained = await json(page, 1).locator('.line').allTextContents();
  expect(JSON.parse(explained.join(''))).toHaveProperty('segments.0.name');
  expect(explained.join('')).not.toContain('"profile"');
  expect(await stored(database, name)).toBe(0);
  await write(page, `PROFILE ${create}`);
  await run(page).click();
  await dialog(page).getByRole('button', { name: 'Run and measure' }).click();
  await ended(page, 'Complete', 'The statement ran; any changes it made were committed.');
  const profiled = await json(page, 2).locator('.line').allTextContents();
  expect(JSON.parse(profiled.join(''))).toHaveProperty('segments.0.profile.work');
  const operators = (lines: string[]) => lines.join('').match(/(?<="id":\d+,"name":)"\w+"/g);
  expect(operators(explained)?.length).toBeGreaterThan(1);
  expect(operators(profiled)).toEqual(operators(explained));
  expect(await stored(database, name)).toBe(1);
  expect(sent).toHaveLength(2);
  await picture(page, 'plan', [['.line', '--text'], ...SHOWN]);
});

test('a new index is said with its job, and has nothing more to show', async ({
  page,
  app: { sent },
}) => {
  await write(page, `CREATE INDEX ON :${label()}(p)`);
  await run(page).click();
  const card = cards(page).first();
  await expect(card.getByRole('heading')).toHaveText('Saved');
  await expect(card.locator('p')).toHaveText([/^Index job \d+: (building|online)\.$/]);
  await expect(card.getByRole('region')).toHaveCount(0);
  expect(sent).toHaveLength(1);
  await picture(page, 'index', SHOWN);
});

test('a write whose answer is too large is said to be committed, without details', async ({
  page,
  database,
  app: { sent },
}) => {
  // Ten megabytes are made, sent and refused as an answer.
  test.setTimeout(90_000);
  const name = label();
  const value = 'x'.repeat(900 * 1024);
  const seeded = await ask(database, `CREATE (:${name} {v: $v})`, new Map([['v', value]]));
  expect(seeded).toContain('"kind":"write"');
  // Twelve copies are over the server's bound on one answer.
  const columns = Array.from({ length: 12 }, (_, n) => `b.v AS c${n}`).join(', ');
  await write(page, `MATCH (b:${name}) SET b.seen = 1 RETURN ${columns}`);
  await run(page).click();
  // Much is made and sent: the end is longer in coming than the other cases wait.
  await expect(cards(page).first().getByRole('heading')).toHaveText('Saved, no details', {
    timeout: 60_000,
  });
  await ended(page, 'Saved, no details', COMMITTED);
  await expect(cards(page).getByRole('region')).toHaveCount(0);
  expect(await ask(database, `MATCH (n:${name}) RETURN n.seen`)).toContain('"values":[1]');
  expect(sent).toHaveLength(1);
  await toned(page, '--ok', 'ok');
  await picture(page, 'committed', SHOWN);
});

test('a read shows its rows and how many, and one with none says so', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  await fill(database, name, 3);
  await write(page, `MATCH (n:${name}) RETURN 7`);
  await run(page).click();
  await ended(page, 'Complete');
  await expect(cards(page).locator('.count')).toHaveText('3 rows');
  await expect(rows(page, 1)).toHaveText(['17', '27', '37']);
  // A whole answer has no box and no line.
  await toned(page, '--ok');
  await expect(cards(page).locator('.stops')).toHaveCount(0);
  // One column: nothing to turn.
  await expect(page.locator('.pager')).toHaveCount(0);
  await tab(page, 1, 'JSON').click();
  await expect(json(page, 1).locator('.line')).toHaveText([
    '{"columns":["expr"],"rows":[',
    '[7],',
    '[7],',
    '[7]',
    ']}',
  ]);
  await picture(page, 'read', [['.line', '--text'], ['.count', '--text-2'], ...SHOWN.slice(0, 1)]);
  await write(page, `MATCH (n:${name}Z) RETURN n`);
  await run(page).click();
  await ended(page, 'Complete', NONE);
  await expect(cards(page).first().getByRole('region')).toHaveCount(0);
  await expect(cards(page).first().locator('.count')).toHaveCount(0);
  expect(sent).toHaveLength(2);
});

/**
 * Puts the page's own server before a relay that stops an answer after its header and two rows. The
 * relay of the other cases reads an answer whole before it passes any of it on.
 */
async function partway(
  page: Page,
  database: string,
  use: (between: ReturnType<typeof holding>) => Promise<void>,
) {
  const between = holding(database, { lines: 3 });
  const front = createServer(between.listener);
  await new Promise<void>((done) => front.listen(0, '127.0.0.1', done));
  const origin = `http://127.0.0.1:${(front.address() as AddressInfo).port}`;
  const server = await staticServer(APP, origin);
  const errors: string[] = [];
  page.on('pageerror', (error) => errors.push(error.message));
  try {
    const name = label();
    await fill(database, name, 3);
    await page.goto(server.origin);
    await expect(page.locator('html[data-ready]')).toHaveCount(1);
    await write(page, `MATCH (n:${name}) RETURN 7`);
    await run(page).click();
    await expect(cards(page).locator('.count')).toHaveText('2 rows');
    await use(between);
    expect([server.violations, errors]).toEqual([[], []]);
  } finally {
    between.close();
    front.closeAllConnections();
    front.close();
    await server.close();
  }
}

const HEADER = '{"columns":["expr"],"rows":[';

withServer(
  'rows are shown before the answer ends, and then the rest',
  async ({ page, database }) => {
    await partway(page, database, async (between) => {
      await ended(page, 'Running');
      await expect(rows(page, 1)).toHaveText(['17', '27']);
      await tab(page, 1, 'JSON').click();
      const lines = json(page, 1).locator('.line');
      // No closing line while there may be more.
      await expect(lines).toHaveText([HEADER, '[7],', '[7],']);
      await picture(page, 'arriving', [
        ['.line', '--text'],
        ['.count', '--text-2'],
      ]);
      // The row that comes comes into the table that is shown.
      await tab(page, 1, 'Table').click();
      for (const handle of between.held()) between.release(handle);
      await ended(page, 'Complete');
      await expect(rows(page, 1)).toHaveText(['17', '27', '37']);
      await tab(page, 1, 'JSON').click();
      await expect(lines).toHaveText([HEADER, '[7],', '[7],', '[7]', ']}']);
      await expect(cards(page).locator('.count')).toHaveText('3 rows');
    });
  },
);

withServer('rows that came stay after a stop, and may not be all', async ({ page, database }) => {
  await partway(page, database, async () => {
    await stop(page, 1).click();
    // Not a read-only run, so a stop with no end from the server leaves the outcome unknown.
    await ended(page, 'Outcome unknown', GAVE_UP, 'Rows may be missing.', UNKNOWN);
    await toned(page, '--unk', 'unk');
    await stops(page, 'unk');
    await tab(page, 1, 'JSON').click();
    await expect(json(page, 1).locator('.line')).toHaveText([HEADER, '[7],', '[7]', ']}']);
    await expect(cards(page).locator('.count')).toHaveText('2 rows');
    await folds(page, 'Outcome unknown', GAVE_UP, 'Rows may be missing.', UNKNOWN);
  });
});

test('a read of more rows than a result keeps is cut, and said to be', async ({
  page,
  database,
  app: { sent },
}) => {
  test.setTimeout(90_000);
  const name = label();
  await fill(database, name, 10_001);
  await write(page, `MATCH (n:${name}) RETURN 7`);
  await run(page).click();
  // Much is made and sent: the end is longer in coming than the other cases wait.
  await expect(cards(page).first().getByRole('heading')).toHaveText('Cut', { timeout: 60_000 });
  await ended(page, 'Cut', 'Cut at 10,000 rows. There may be more rows.', KEEPS);
  await expect(cards(page).locator('.count')).toHaveText('10,000 rows');
  await toned(page, '--warn', 'warn');
  await stops(page, 'warn');
  await tab(page, 1, 'JSON').click();
  await toned(page, '--warn', 'warn');
  const box = json(page, 1);
  await box.focus();
  await page.keyboard.press('End');
  const lines = box.locator('.line');
  await expect(lines.last()).toHaveText(']}');
  await expect(lines.last()).toBeInViewport();
  await expect(lines.nth(-2)).toHaveText('[7]');
  expect(await lines.count()).toBeLessThan(40);
  await picture(page, 'cut', SHOWN);
  await folds(page, 'Cut', 'Cut at 10,000 rows. There may be more rows.', KEEPS);
  expect(sent).toHaveLength(1);
});

test('a read of more bytes than a result keeps is cut, and said to be', async ({
  page,
  database,
  app: _,
}) => {
  // Fifty megabytes are sent.
  test.setTimeout(90_000);
  const name = label();
  await fill(database, name, 6_000);
  await write(page, `MATCH (n:${name}) RETURN '${'x'.repeat(10_000)}' AS v`);
  await run(page).click();
  // Much is made and sent: the end is longer in coming than the other cases wait.
  await expect(cards(page).first().getByRole('heading')).toHaveText('Cut', { timeout: 60_000 });
  await ended(page, 'Cut', 'Cut at 50 MiB. There may be more rows.', KEEPS);
  await expect(cards(page).locator('.count')).toHaveText(/^5,\d{3} rows$/);
  await toned(page, '--warn', 'warn');
  await stops(page, 'warn');
});

test('rows and then an error are an answer that ended early', async ({
  page,
  database,
  app: { between },
}) => {
  const name = label();
  await fill(database, name, 2);
  // The server is not seen to fail after a row: its terminal is altered on the way.
  const message = 'The operation encountered an incompatible value type.';
  between.alter(
    '"kind":"clean","stats":{"rows_returned":2}',
    `"kind":"error","code":"TYPE_ERROR","message":"${message}"`,
  );
  await write(page, `MATCH (n:${name}) RETURN 7`);
  await run(page).click();
  await ended(page, 'Ended early', `${message} (TYPE_ERROR)`, 'Rows may be missing.');
  await expect(rows(page, 1)).toHaveText(['17', '27']);
  await toned(page, '--warn', 'warn');
  await stops(page, 'warn');
  await picture(page, 'early', [
    ['.card h2 .end', '--warn'],
    ['.card p', '--text'],
    ['.stops', '--warn'],
  ]);
  await tab(page, 1, 'JSON').click();
  await folds(page, 'Ended early', `${message} (TYPE_ERROR)`, 'Rows may be missing.');
  // The line is under the table still.
  await tab(page, 1, 'Table').click();
  await stops(page, 'warn');
});

test('a statement is put back whole in the editor, not run, and the draft can be had again', async ({
  page,
  app: { sent },
}) => {
  // Longer than a card draws, over two lines, with a mark that reorders and a letter it would move.
  const statement = `CREATE (:${label()})\nRETURN '\u202e\u05d0${'x'.repeat(1_200)}'`;
  // The editor draws the mark as its escape, and keeps the character.
  const drawn = statement.replace('\u202e', '\\u202E');
  await write(page, statement);
  await run(page).click();
  await ended(page, 'Saved');
  const draft = 'MATCH (draft)';
  await write(page, draft);
  // Both clicks of a double click: one step to undo.
  await button(page, 'Put in editor: result 1').dblclick();
  await expect(editor(page)).toBeFocused();
  await expect.poll(() => lines(page)).toBe(drawn);
  expect(sent).toHaveLength(1);
  await page.keyboard.press('ControlOrMeta+z');
  await expect.poll(() => lines(page)).toBe(draft);
  await button(page, 'Put in editor: result 1').click();
  await expect(editor(page)).toBeFocused();
  await editor(page).press('ControlOrMeta+Enter');
  await ended(page, 'Saved');
  expect(sent.map((each) => each.statement)).toEqual([statement, statement]);
});

const readOnly = (page: Page) => page.getByRole('switch', { name: 'Read-only' });
const SAYS_READ_ONLY = 'Read-only: the server refuses any change.';
const INVALID = 'The query is not valid for this operation. (INVALID_QUERY)';
const READ_REFUSES = 'This run was read-only: a statement that changes data is refused.';

test('read-only is off in a new tab, and on it sends every run to be read only', async ({
  page,
  database,
  app: { sent },
}) => {
  const name = label();
  const line = page.locator('.lock');
  await expect(readOnly(page)).toHaveAttribute('aria-checked', 'false');
  await expect(line).toHaveText('');
  await readOnly(page).press('Space');
  await expect(readOnly(page)).toHaveAttribute('aria-checked', 'true');
  await expect(line).toHaveText(SAYS_READ_ONLY);
  await write(page, `CREATE (:${name})`);
  await run(page).click();
  const card = cards(page).first();
  await expect(card.getByRole('heading')).toHaveText('Failed');
  await expect(card.locator('.tag')).toHaveText('Read-only');
  await expect(card.locator('p')).toHaveText([INVALID, READ_REFUSES]);
  expect(await stored(database, name)).toBe(0);
  // It asks nothing before a PROFILE, which can change nothing now.
  await write(page, `PROFILE MATCH (n:${name}) RETURN n`);
  await run(page).click();
  await ended(page, 'Complete', 'The statement ran. It was sent read-only, so it changed nothing.');
  await expect(dialog(page)).toHaveCount(0);
  expect(sent.map(({ mode }) => mode)).toEqual(['read', 'read']);
  const most = { timeout_ms: 300_000 };
  expect(sent.map((body) => body.requested_deadline)).toEqual([most, most]);
  await picture(page, 'readonly', [
    ['.lock', '--accent-text'],
    ['.card .tag', '--accent-text'],
    ['.switch', '--text'],
  ]);

  await page.reload();
  await expect(readOnly(page)).toHaveAttribute('aria-checked', 'true');
  await expect(line).toHaveText(SAYS_READ_ONLY);
  const other = await page.context().newPage();
  await other.goto(page.url());
  await expect(readOnly(other)).toHaveAttribute('aria-checked', 'false');
  await other.close();
  // Held down, it turns off once; what runs then may write again.
  await readOnly(page).focus();
  for (let again = 0; again < 4; again++) await page.keyboard.down('Enter');
  await page.keyboard.up('Enter');
  await expect(readOnly(page)).toHaveAttribute('aria-checked', 'false');
  await expect(line).toHaveText('');
  await write(page, `CREATE (:${name})`);
  await run(page).click();
  await ended(page, 'Saved', NONE);
  await expect(cards(page).first().locator('.tag')).toHaveCount(0);
  expect(sent.at(-1)?.mode).toBe('auto');
});

test('a raised time limit is warned of, sent with one run, and not there in read-only', async ({
  page,
  app: { sent },
}) => {
  const limit = page.getByRole('combobox', { name: 'Time limit' });
  const warned = page.locator('.raised');
  await expect(limit).toHaveValue('20000');
  await expect(limit).toHaveAccessibleDescription('For the next run only. Up to 300 s.');
  await expect(limit.locator('option')).toHaveText(['20 s (normal)', '60 s', '120 s', '300 s']);
  await expect(warned).toHaveText('');
  await limit.selectOption('60000');
  await expect(warned).toHaveText(
    'Next run only: 60 s. With a limit this long, a broken connection could, rarely, run the statement twice.',
  );
  // A PROFILE that is not confirmed was not run.
  await write(page, 'PROFILE MATCH (n:None) RETURN n');
  await run(page).click();
  await dialog(page).getByRole('button', { name: 'Cancel' }).click();
  await expect(limit).toHaveValue('60000');
  await picture(page, 'limit', [
    ['.raised', '--warn'],
    ['#limit-said', '--text-2'],
    ['select', '--text'],
  ]);
  await write(page, 'MATCH (n:None) RETURN n');
  await run(page).click();
  await expect(limit).toHaveValue('20000');
  await expect(warned).toHaveText('');
  await run(page).click();
  // Both answered, so both requests have been seen.
  await expect(cards(page).getByRole('heading')).toHaveText(['Complete', 'Complete']);
  expect(sent.map((body) => body.requested_deadline)).toEqual([
    { timeout_ms: 60_000 },
    { timeout_ms: 20_000 },
  ]);
  await limit.selectOption('300000');
  await readOnly(page).click();
  await expect(limit).toHaveCount(0);
  await expect(page.locator('#limit-said')).toHaveCount(0);
  await expect(warned).toHaveText('');
  await readOnly(page).click();
  await expect(limit).toHaveValue('20000');
});

test('an unknown outcome is offered nothing that runs it again', async ({
  page,
  app: { between, sent },
}) => {
  between.set('break');
  await write(page, `CREATE (:${label()})`);
  await run(page).click();
  await ended(page, 'Outcome unknown', 'The connection to the server broke.', UNKNOWN);
  await offersNoRepeat(page, 1);
  await button(page, 'Put in editor: result 1').click();
  await button(page, 'Close result 1').click();
  await expect(cards(page)).toHaveCount(0);
  expect(sent).toHaveLength(1);
});

const [OURS, THEIRS] = ['"format_version":3', '"format_version":4'];
const VERSIONS = 'This server and this page speak different wire versions. Reload the page.';
const panel = (page: Page) => page.getByRole('alert');
const PANEL =
  'Reload this page. The server and this page speak different wire versions. Reloading clears the editor, the results and the history of this page.';

test('an answer in another version asks for a reload, and nothing more is sent', async ({
  page,
  app: { between, sent },
}) => {
  await write(page, `CREATE (:${label()})`);
  await run(page).click();
  await ended(page, 'Saved', NONE);
  await expect(panel(page)).toHaveCount(0);
  between.alter(OURS, THEIRS);
  const statement = `CREATE (:${label()})`;
  await write(page, statement);
  await run(page).click();
  await expect(panel(page).locator('p')).toHaveText(PANEL);
  await ended(page, 'Outcome unknown', VERSIONS, UNKNOWN);
  // The focus is left where the press put it.
  await expect(run(page)).toBeFocused();
  await expect(run(page)).toHaveAttribute('aria-disabled', 'true');
  await expect(run(page)).toHaveAccessibleDescription(PANEL);
  await expect(page.locator('#busy')).toHaveText('');
  // The library's click waits for a button that says it can be pressed.
  await run(page).click({ force: true });
  await editor(page).press('ControlOrMeta+Enter');
  await write(page, 'PROFILE MATCH (n) RETURN n');
  await editor(page).press('ControlOrMeta+Enter');
  await expect(dialog(page)).toHaveCount(0);
  await expect(cards(page)).toHaveCount(2);
  // What was there is read and used as before.
  await button(page, 'Put in editor: result 2').click();
  expect(await lines(page)).toBe(statement);
  expect(sent).toHaveLength(2);
  await picture(page, 'reload', [
    ['.stale p', '--text'],
    ['.stale button', '--text'],
    ['.top button.run', '--text-2'],
  ]);
  await panel(page).getByRole('button', { name: 'Reload' }).click();
  await expect(panel(page)).toHaveCount(0);
  await expect(cards(page)).toHaveCount(0);
  await expect(page.locator('html[data-ready]')).toHaveCount(1);
  // Nothing is left of the text: the line that shows is the one of an empty editor.
  expect(await lines(page)).toBe('Write a statement');
});

test('a page that goes stale while PROFILE is asked about sends nothing', async ({
  page,
  app: { between, sent },
}) => {
  between.set('hold');
  between.alter(OURS, THEIRS);
  await write(page, `CREATE (:${label()})`);
  await run(page).click();
  await expect.poll(between.held).toBe(1);
  await write(page, 'PROFILE MATCH (n:None) RETURN n');
  await run(page).click();
  await expect(dialog(page)).toBeVisible();
  between.release();
  // Behind the dialog, where it is not yet to be found by its role.
  await expect(page.locator('.stale')).toBeVisible();
  await dialog(page).getByRole('button', { name: 'Run and measure' }).click();
  await expect(dialog(page)).toHaveCount(0);
  await expect(cards(page)).toHaveCount(1);
  expect(sent).toHaveLength(1);
});

for (const [how, mark, ...said] of [
  ['release', 'Saved', NONE],
  ['cut', 'Outcome unknown', 'The connection to the server broke.', UNKNOWN],
] as const) {
  test(`a write on its way when the page goes stale still ends as ${mark}`, async ({
    page,
    app: { between },
  }) => {
    between.set('hold');
    await write(page, `CREATE (:${label()})`);
    await run(page).click();
    await expect.poll(between.held).toBe(1);
    between.set('pass');
    between.alter(OURS, THEIRS);
    await write(page, 'MATCH (n:None) RETURN n');
    await run(page).click();
    await expect(panel(page)).toBeVisible();
    between[how]();
    const card = cards(page).last();
    await expect(card.getByRole('heading')).toHaveText(mark);
    await expect(card.locator('p')).toHaveText(said);
    await expect(panel(page)).toBeInViewport();
  });
}

for (const [how, mark, ...said] of [
  ['hold-until-cancel', 'Saved', NONE, VERSIONS],
  ['hold', 'Outcome unknown', GAVE_UP, UNKNOWN, VERSIONS],
] as const) {
  test(`a cancel answered in another version is said of a result that is ${mark}`, async ({
    page,
    app: { between },
  }) => {
    between.set(how);
    between.alter(OURS, THEIRS, '/query/cancel');
    await write(page, `CREATE (:${label()})`);
    await run(page).click();
    await expect.poll(between.held).toBe(1);
    // Only the statement is held: the cancel is answered.
    if (how === 'hold') between.set('pass');
    await stop(page, 1).click();
    await ended(page, mark, ...said);
    await expect(panel(page)).toBeVisible();
    await expect(run(page)).toHaveAttribute('aria-disabled', 'true');
  });
}

test('a closed result is gone, and the focus stays among what is left', async ({
  page,
  app: { sent },
}) => {
  for (const n of [1, 2, 3, 4]) {
    await write(page, `CREATE (:${label()}) RETURN ${n}`);
    await run(page).click();
    await ended(page, 'Saved');
  }
  const card = (n: number) => page.getByRole('article', { name: `Result ${n}, Saved` });
  await button(page, 'Fold result 4').click();
  // Another result comes: the folded one stays folded.
  await write(page, `CREATE (:${label()}) RETURN 5`);
  await run(page).click();
  await ended(page, 'Saved');
  await expect(button(page, 'Unfold result 4')).toBeVisible();
  await expect(json(page, 4)).toHaveCount(0);
  await button(page, 'Close result 5').press('Enter');
  await picture(page, 'folded', [
    ['.card h2', '--text'],
    ['.tools button', '--text'],
    ['.grid td .cell', '--text'],
  ]);
  // Every card as tall as the next, so that one that moves up puts its buttons where these were.
  await button(page, 'Unfold result 4').click();
  // The newest is first. One in the middle: the focus goes to the one after it.
  await button(page, 'Close result 3').press('Enter');
  await expect(card(3)).toHaveCount(0);
  await expect(card(2)).toBeFocused();
  // A double click closes one, not also the one that moves under the pointer.
  await button(page, 'Close result 4').dblclick();
  await expect(card(4)).toHaveCount(0);
  await expect(cards(page)).toHaveCount(2);
  // The last of the feed: to the one before.
  await button(page, 'Close result 1').press('Enter');
  await expect(card(2)).toBeFocused();
  await button(page, 'Close result 2').press('Enter');
  await expect(cards(page)).toHaveCount(0);
  await expect(run(page)).toBeFocused();
  await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
  expect(sent).toHaveLength(5);
});

test('the console is pictured, and what it says can be read', async ({
  page,
  app: { between },
}) => {
  const said: [string, string][] = [
    ['.card h2', '--text'],
    ['.card p', '--text'],
    ['.card pre', '--text-2'],
    ['.top button.run', '--on-accent'],
  ];
  await picture(page, 'empty', [
    ['.empty p', '--text-2'],
    ['.top button.run', '--on-accent'],
  ]);
  between.set('hold');
  await write(page, "MATCH (p:Person {name: 'Ada'}) RETURN p");
  await run(page).click();
  await toned(page, '--accent-text');
  await picture(page, 'running', [
    ['.card h2', '--text'],
    ['.card button', '--text'],
    ['.top button.run', '--on-accent'],
  ]);
  await run(page).click();
  await run(page).click();
  await picture(page, 'three', [
    ['#busy', '--text-2'],
    ['.top button.run', '--text-2'],
  ]);
  // The worker is not told, so that the card stays stopping for as long as the pictures take: the
  // client's own wait would end it after 2 s.
  await page.evaluate(() => {
    const post = Worker.prototype.postMessage;
    Worker.prototype.postMessage = function (this: Worker, ...given: unknown[]) {
      if ((given[0] as { type?: unknown }).type !== 'stop') Reflect.apply(post, this, given);
    };
  });
  await stop(page, 3).click();
  const stopping = cards(page).first();
  await expect(stopping.locator('p')).toHaveText(['Stopping. Waiting for the answer.']);
  await expect(stop(page, 3)).toHaveAttribute('aria-disabled', 'true');
  await picture(page, 'stopping', [
    ['.card p', '--text'],
    ['.card button[aria-disabled="true"]', '--text-2'],
  ]);
  between.set('pass');
  between.release();
  await expect(page.getByRole('button', { name: /^Stop/ })).toHaveCount(0);
  await write(page, `CREATE (:${label()})`);
  await run(page).click();
  await ended(page, 'Saved', NONE);
  await toned(page, '--ok');
  await picture(page, 'saved', said);
  await write(page, 'MATCH (');
  await run(page).click();
  await expect(cards(page).first().getByRole('heading')).toHaveText('Failed');
  await toned(page, '--fail', 'fail');
  await picture(page, 'failed', said);
  between.set('break');
  await write(page, `CREATE (:${label()})`);
  await run(page).click();
  await ended(page, 'Outcome unknown', 'The connection to the server broke.', UNKNOWN);
  await toned(page, '--unk', 'unk');
  // The shape says the end too, and not the colour alone.
  const drawing = (name: string) =>
    page.getByRole('heading', { name, exact: true }).first().locator('svg').innerHTML();
  expect(await drawing('Outcome unknown')).not.toBe(await drawing('Complete'));
  await picture(page, 'unknown', said);
  await write(page, 'PROFILE MATCH (n) RETURN n');
  await run(page).click();
  await picture(page, 'confirm', [
    ['dialog h2', '--text'],
    ['dialog p', '--text'],
    ['dialog button.run', '--on-accent'],
  ]);
});

test('each end that a result can come to is drawn unlike the others', async ({
  page,
  database,
  app: { between },
}) => {
  const name = label();
  await fill(database, name, 10_001);
  /** Answers the next statement with a document of this shape, in the page's version. */
  const answer = (document: (handle: string) => object) =>
    page.context().route(
      '**/query',
      (route) => {
        const { format_version, query_handle } = route.request().postDataJSON();
        const body = JSON.stringify({ format_version, ...document(query_handle) });
        return route.fulfill({ contentType: 'application/json', body });
      },
      { times: 1 },
    );
  const ends = async (statement: string, mark: string) => {
    await write(page, statement);
    await run(page).click();
    await expect(cards(page).first().getByRole('heading')).toHaveText(mark);
  };
  await ends('RETURN 1', 'Complete');
  await ends('MATCH (', 'Failed');
  await ends(`MATCH (n:${name}) RETURN 7`, 'Cut');
  await answer(() => ({
    code: 'CANCELLED',
    message: 'The operation was cancelled before commit.',
  }));
  await ends('RETURN 2', 'Stopped');
  await answer(() => ({
    code: 'DEADLINE_EXCEEDED',
    message: 'The operation deadline expired before commit.',
  }));
  await ends('RETURN 3', 'Time limit reached');
  await answer((handle) => ({ handle, effective_deadline: null, body: { kind: 'committed' } }));
  await ends('RETURN 4', 'Saved, no details');
  between.set('break');
  await ends(`CREATE (:${label()})`, 'Outcome unknown');

  const drawn = await cards(page)
    .locator('h2 .end')
    .evaluateAll((marks) =>
      marks.map((mark) => [
        mark.textContent,
        `${getComputedStyle(mark).color} ${mark.querySelector('svg')?.innerHTML}`,
      ]),
    );
  expect(drawn).toHaveLength(7);
  expect(new Set(drawn.map(([said]) => said)).size).toBe(7);
  expect(new Set(drawn.map(([, look]) => look)).size).toBe(7);
});

test('a new result is brought into sight, by the button and by the keys', async ({
  page,
  app: { sent },
}) => {
  const feed = page.locator('.feed');
  const top = () => feed.evaluate((box) => box.scrollTop);
  const complete = async (count: number) => {
    await expect(cards(page)).toHaveCount(count);
    await expect(cards(page).first().getByRole('heading')).toHaveText('Complete');
  };
  await write(page, 'RETURN 0');
  for (let count = 1; count <= 6; count++) {
    await run(page).click();
    await complete(count);
  }
  for (const [n, press] of [
    () => run(page).click(),
    () => editor(page).press('ControlOrMeta+Enter'),
  ].entries()) {
    await feed.evaluate((box) => box.scrollTo(0, box.scrollHeight));
    expect(await top()).toBeGreaterThan(0);
    await press();
    await complete(7 + n);
    expect(await top()).toBe(0);
    await expect(cards(page).first()).toBeInViewport();
  }
  // Closing the newest is no new result. The focus, which goes to the card after it, may scroll to
  // it; the page itself puts the feed nowhere, which is seen by what it sets.
  await feed.evaluate((box) => {
    const own = Object.getOwnPropertyDescriptor(Element.prototype, 'scrollTop');
    Object.defineProperty(box, 'scrollTop', {
      get: () => own?.get?.call(box),
      set: (to: number) => {
        box.setAttribute('data-put', '');
        own?.set?.call(box, to);
      },
    });
  });
  await button(page, 'Close result 8').click();
  await expect(cards(page)).toHaveCount(7);
  await expect(feed).not.toHaveAttribute('data-put');
  // And the next new one is put at the top, as this watch sees.
  await run(page).click();
  await complete(8);
  await expect(feed).toHaveAttribute('data-put', '');
  expect(sent).toHaveLength(9);
});

test('the oldest result is let go past ten, said above the others, the focus handed on', async ({
  page,
  app: { sent },
}) => {
  const removed = page.locator('.removed');
  await write(page, 'RETURN 0');
  for (let count = 1; count <= 10; count++) {
    await run(page).click();
    await expect(cards(page)).toHaveCount(count);
  }
  await expect(removed).toHaveText('');
  // The focus stays on the oldest card, as it would where a result goes while being read.
  const oldest = page.getByRole('article', { name: /^Result 1,/ });
  await oldest.focus();
  // A press while Run refuses would start nothing.
  await expect(run(page)).toHaveAttribute('aria-disabled', 'false');
  await run(page).evaluate((element: HTMLElement) => element.click());
  await expect(removed).toHaveText('The oldest result was removed. This page keeps 10.');
  await expect(oldest).toHaveCount(0);
  await expect(cards(page)).toHaveCount(10);
  await expect(page.getByRole('article', { name: /^Result 2,/ })).toBeFocused();
  await expect(page.locator('.feed > :first-child')).toHaveClass('removed');
  expect(sent).toHaveLength(11);
});

test('the empty page offers statements, which are put in the editor and run by none', async ({
  page,
  app: { sent },
}) => {
  const starts = page.locator('.empty button');
  await expect(starts).toHaveCount(3);
  const offered = await starts.allTextContents();
  await starts.nth(1).press('Enter');
  await expect(editor(page)).toBeFocused();
  expect(await lines(page)).toBe(offered[1]);
  await starts.nth(0).click();
  expect(await lines(page)).toBe(offered[0]);
  expect(sent).toHaveLength(0);
  // Each of them is a statement that the server takes.
  for (const [n, statement] of offered.entries()) {
    await write(page, statement);
    await run(page).click();
    await expect(cards(page)).toHaveCount(n + 1);
    await expect(cards(page).first().getByRole('heading')).toHaveText('Complete');
  }
});

test('a line of a table’s JSON that is cut is read whole', async ({ page, app: { sent } }) => {
  await write(page, `RETURN '${'x'.repeat(12_000)}END' AS long`);
  await run(page).click();
  await expect(cards(page).first().getByRole('heading')).toHaveText('Complete');
  await tab(page, 1, 'JSON').click();
  const whole = json(page, 1).getByRole('button', { name: 'Whole line 2' });
  await whole.press('Enter');
  await expect(details(page, 1).locator('pre')).toContainText('xxxEND');
  await page.keyboard.press('Escape');
  await expect(whole).toBeFocused();
  expect(sent).toHaveLength(1);
});
