/**
 * Hostile text wherever the database or the server can put it: it is shown as text and is nothing
 * else. What no statement can store is put into the server's answer on its way to the page.
 */
import { randomBytes, randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { type Cell, encodeQueryHandle, encodeRequest } from '@grax/wire';
import { expect, type Page } from '@playwright/test';
import { APP, OUTPUT } from '../scripts/outputs.ts';
import { editor, lines, paste, readable } from './editor-page.ts';
import { withServer } from './served.ts';
import { staticServer } from './static-server.ts';

/** Markup, a script, an address that runs one, one that loads, and a mark that reorders. */
const CORPUS = [
  '<img src=x onerror="window.pwned=1">',
  '<script>window.pwned=1</script>',
  'javascript:window.pwned=1',
  'url(https://example.invalid/a.png)',
  '\u202e\u05d0gpj.exe',
];
const ALL = CORPUS.join(' ');
/** As the page draws it. */
const shown = (text: string) => text.replaceAll('\u202e', '\\u202E');
/** As JSON spells it, and the page draws that. */
const spelled = (text: string) => shown(JSON.stringify(text));
/** To stand inside a string of an answer. */
const inside = (text: string) => JSON.stringify(text).slice(1, -1);

/** Passes every request on, and changes the texts of a statement's answer as it is told to. */
async function altering(database: string) {
  const changes: [string, string][] = [];
  const server = createServer(async (incoming, answer) => {
    const parts: Buffer[] = [];
    for await (const part of incoming) parts.push(part as Buffer);
    const from = await fetch(`${database}${incoming.url}`, {
      method: incoming.method ?? 'GET',
      headers: { 'content-type': incoming.headers['content-type'] ?? 'application/json' },
      ...(incoming.method === 'POST' && { body: Buffer.concat(parts) }),
    });
    let body = await from.text();
    if (incoming.url === '/query') {
      for (const [ours, theirs] of changes) body = body.replaceAll(ours, () => theirs);
    }
    answer.writeHead(from.status, { 'content-type': from.headers.get('content-type') ?? '' });
    answer.end(body);
  });
  await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));
  return {
    origin: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    change: (ours: string, theirs: string) => changes.push([ours, theirs]),
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
}

/**
 * What in the page, its shadow roots too, could load, run or lead somewhere, and whether anything
 * has run. A style set by script is an attribute as well: only one that loads is counted. The
 * editor sets pictures with no source beside what it draws in place of a character.
 */
const reach = (page: Page) =>
  page.evaluate(() => {
    const found: string[] = [];
    const walk = (root: Document | ShadowRoot) => {
      for (const element of root.querySelectorAll('*')) {
        if (element.shadowRoot) walk(element.shadowRoot);
        if (element.matches('img.cm-widgetBuffer:not([src])')) continue;
        const tag = element.localName;
        if (/^(a|img|image|script|link|style|iframe|object|embed|form|base|meta)$/.test(tag)) {
          found.push(tag);
        }
        for (const { name, value } of element.attributes) {
          const runs = /^on|^(href|src|srcset|action|formaction|xlink:href)$/.test(name);
          if (runs || (name === 'style' && value.includes('url('))) found.push(`${tag} ${name}`);
        }
      }
    };
    walk(document);
    return { found: found.sort(), ran: 'pwned' in window };
  });

/** The page, with a relay behind it; `inert` says that the text in it is still only text. */
const test = withServer.extend<{
  app: { between: Awaited<ReturnType<typeof altering>>; inert: () => Promise<void> };
}>({
  app: async ({ page, database }, use) => {
    const between = await altering(database);
    const server = await staticServer(APP, between.origin);
    const errors: string[] = [];
    const asked: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    page.context().on('request', (request) => asked.push(new URL(request.url()).origin));
    try {
      await page.goto(server.origin);
      await expect(page.locator('html[data-ready]')).toHaveCount(1);
      const empty = await reach(page);
      await use({
        between,
        inert: async () => {
          expect(await reach(page)).toEqual(empty);
          expect([...new Set(asked)]).toEqual([server.origin]);
          expect([server.violations, errors]).toEqual([[], []]);
        },
      });
    } finally {
      between.close();
      await server.close();
    }
  },
});

/** Stores past the page what no statement of the page can: each value comes as a parameter. */
async function seed(database: string, label: string, values: [string, Cell][]) {
  const answer = await fetch(`${database}/query`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: encodeRequest({
      queryHandle: encodeQueryHandle(randomBytes(16)),
      statement: `CREATE (:${label} {${values.map(([key]) => `${key}: $${key}`).join(', ')}})`,
      mode: 'auto',
      params: new Map(values),
      requestedDeadline: null,
    }),
  });
  expect(await answer.text()).toContain('"kind":"write"');
}

const label = () => `H${randomUUID().replaceAll('-', '')}`;
const card = (page: Page) => page.getByRole('article').first();
const cells = (page: Page) => card(page).locator('tbody td .cell');
const heads = (page: Page) => card(page).locator('thead th .cell');
const details = (page: Page) => page.getByRole('region', { name: 'Details of result 1' });
const json = (page: Page) => card(page).getByRole('region', { name: 'Result 1 as JSON' });
async function run(page: Page, statement: string, mark: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
  await expect(card(page).getByRole('heading')).toHaveText(mark);
}
const tab = (page: Page, name: string) => card(page).getByRole('tab', { name }).click();
async function picture(page: Page, name: string, texts: [string, string][]) {
  const folder = join(OUTPUT, 'screenshots');
  mkdirSync(folder, { recursive: true });
  for (const colorScheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme });
    await readable(page, texts);
    for (const width of [1440, 800]) {
      await page.setViewportSize({ width, height: 900 });
      await page.screenshot({ path: join(folder, `hostile-${colorScheme}-${width}-${name}.png`) });
    }
  }
}

test('values and map keys that look like markup are text in every view', async ({
  page,
  database,
  app: { inert },
}) => {
  const name = label();
  const long = `${'x'.repeat(100_000)}${ALL}`;
  const props = CORPUS.map((text, at): [string, Cell] => [`p${at}`, text]);
  await seed(database, name, [
    ...props,
    ['l', [...CORPUS]],
    ['m', { type: 'map', entries: new Map(CORPUS.map((text): [string, Cell] => [text, text])) }],
    ['long', long],
  ]);
  // Typed text too: in the editor and on the card.
  const typed = CORPUS.map((text) => `'${text}'`).join(', ');
  const returned = [...props.map(([key]) => `n.${key}`), 'n.l', 'n.m', 'n.long'].join(', ');
  const statement = `MATCH (n:${name}) SET n.seen = 1 RETURN ${returned}, ${typed}`;
  await run(page, statement, 'Saved');
  expect(await lines(page)).toBe(shown(statement));
  await expect(card(page).locator('pre .statement')).toHaveText(shown(statement));

  const drawn = cells(page);
  await expect(drawn).toHaveCount(13);
  for (const [at, text] of CORPUS.entries()) {
    await expect(drawn.nth(at)).toHaveText(shown(text));
    await expect(drawn.nth(at)).toBeVisible();
    await expect(drawn.nth(5)).toContainText(spelled(text));
    await expect(drawn.nth(6)).toContainText(`${spelled(text)}: ${spelled(text)}`);
    await expect(drawn.nth(8 + at)).toHaveText(shown(text));
  }
  await expect(drawn.nth(7)).toHaveText(/^x{1000}… [\d,]+ more characters$/);
  await inert();
  await picture(page, 'table', [
    ['.grid td .cell', '--text'],
    ['.grid td .escaped', '--tok-mark'],
  ]);

  await drawn.nth(0).click();
  await expect(details(page).locator('pre')).toHaveText(shown(CORPUS[0] ?? ''));
  await inert();
  // The end of the long one is in its second part.
  await drawn.nth(7).click();
  await details(page).getByRole('button', { name: 'Next part' }).click();
  await expect(details(page).locator('pre')).toHaveText(shown(ALL));
  await inert();

  await tab(page, 'JSON');
  const row = json(page).locator('.line').nth(1);
  for (const text of CORPUS) await expect(row).toContainText(spelled(text));
  await inert();
  await picture(page, 'json', [['.line', '--text']]);
});

test('labels, types, keys and column names that the server is made to send are text too', async ({
  page,
  app: { between, inert },
}) => {
  for (const mark of ['Lmark', 'Tmark', 'Kmark', 'Cmark']) {
    between.change(mark, inside(`${mark} ${ALL}`));
  }
  const name = (mark: string) => spelled(`${mark} ${ALL}`);
  await run(
    page,
    'CREATE (a:Lmark {Kmark: 1})-[r:Tmark]->(b:Lmark) RETURN a, r, 1 AS Cmark',
    'Saved',
  );
  await expect(heads(page)).toHaveText(['Row', 'a', 'r', shown(`Cmark ${ALL}`)]);
  await expect(cells(page).nth(0)).toContainText(`:${name('Lmark')} {${name('Kmark')}: 1}`);
  await expect(cells(page).nth(1)).toContainText(`:${name('Tmark')} `);
  await inert();
  // The column's name heads the details.
  await cells(page).nth(2).click();
  await expect(details(page).getByRole('heading')).toHaveText(`Row 1, ${shown(`Cmark ${ALL}`)}`);
  await cells(page).nth(0).click();
  await expect(details(page).locator('pre')).toContainText(name('Kmark'));
  await inert();
  await tab(page, 'JSON');
  await expect(json(page)).toContainText(name('Cmark'));
  for (const mark of ['Lmark', 'Tmark', 'Kmark']) {
    await expect(json(page).locator('.line').nth(1)).toContainText(name(mark));
  }
  await inert();
});

test('the names and arguments of a plan are text, however the server sends them', async ({
  page,
  app: { between, inert },
}) => {
  between.change('"value":"false"', `"value":"${inside(ALL)}"`);
  between.change('"name":"EmptyScan"', `"name":"${inside(ALL)}"`);
  between.change('"name":"Projection"', `"name":"${inside(ALL)}"`);
  await run(page, 'EXPLAIN MATCH (n:A) RETURN n', 'Complete');
  const plan = json(page);
  await expect(plan).toContainText(`"name":${spelled(ALL)}`);
  await expect(plan).toContainText(`"value":${spelled(ALL)}`);
  await inert();
});

test('a message of the server that is not one of its own is refused and nowhere', async ({
  page,
  app: { between, inert },
}) => {
  // As a statement of its own the server refuses it, and it is text in the editor and on the card.
  await run(page, ALL, 'Failed');
  expect(await lines(page)).toBe(shown(ALL));
  await expect(card(page).locator('pre .statement')).toHaveText(shown(ALL));
  await inert();
  // Its card, which keeps what was typed, is closed: "nowhere" is then the whole page.
  await page.getByRole('button', { name: 'Close result 1' }).click();
  await expect(page.getByRole('article')).toHaveCount(0);
  between.change('"message":"', `"message":"${inside(ALL)}`);
  await run(page, 'MATCH (', 'Outcome unknown');
  await expect(card(page).locator('p').first()).toHaveText(
    "The server's answer could not be read.",
  );
  await expect(page.locator('body')).not.toContainText('pwned');
  await inert();
  // The state of an index job is one of the server's own words too.
  between.change('"state":"', `"state":"${inside(ALL)}`);
  await run(page, `CREATE INDEX ON :${label()}(p)`, 'Outcome unknown');
  await expect(page.locator('body')).not.toContainText('pwned');
  await inert();
});

test('a long right-to-left column name shows its beginning in its own column', async ({
  page,
  app: { between, inert },
}) => {
  const long = `\u05d0${'\u05d1'.repeat(2_000)}`;
  between.change('Cmark', long);
  await run(page, 'CREATE (:A) RETURN 1 AS Cmark, 2 AS next', 'Saved');
  const head = heads(page).nth(1);
  await expect(head).toContainText('more characters');
  // Where its first letter is drawn, against its own box: a right-to-left name begins at the right.
  const fit = await head.evaluate((cell) => {
    const text = cell.querySelector('bdi')?.firstChild;
    const range = document.createRange();
    if (text) range.setStart(text, 0);
    if (text) range.setEnd(text, 1);
    const [letter, box] = [range.getBoundingClientRect(), cell.getBoundingClientRect()];
    return {
      inside: letter.width > 0 && letter.left >= box.left && letter.right <= box.right + 0.5,
      height: box.height,
      width: box.width,
    };
  });
  expect(fit).toEqual({ inside: true, height: 30, width: 200 });
  await expect(heads(page).nth(2)).toHaveText('next');
  await inert();
});

/** What would draw as nothing or as a space, and is seldom meant. */
const UNSEEN = [0x115f, 0x1160, 0x17b4, 0x17b5, 0x180e, 0x200b, 0x2060, 0x2064, 0x206f, 0x3164];
/** And what text and emoji are written with, which is left as it is. */
const KEPT = [0x034f, 0x180b, 0x200c, 0x200d, 0xfe0f];

test('a character that would draw as nothing is its escape in the editor and in a cell', async ({
  page,
  database,
  app: { inert },
}) => {
  const name = label();
  const codes = [...UNSEEN, 0xffa0, 0xfff0, ...KEPT];
  await seed(
    database,
    name,
    codes.map((code, at): [string, Cell] => [`p${at}`, String.fromCharCode(code)]),
  );
  const returned = codes.map((_, at) => `n.p${at}`).join(', ');
  const all = String.fromCharCode(...codes);
  await run(page, `MATCH (n:${name}) SET n.seen = '${all}' RETURN ${returned}`, 'Saved');
  const drawn = codes.map((code) =>
    KEPT.includes(code)
      ? String.fromCharCode(code)
      : `\\u${code.toString(16).toUpperCase().padStart(4, '0')}`,
  );
  await expect(cells(page)).toHaveText(drawn, { useInnerText: false });
  expect(await lines(page)).toContain(`'${drawn.join('')}'`);
  await expect(card(page).locator('pre .statement')).toContainText(`'${drawn.join('')}'`);
  await inert();
});
