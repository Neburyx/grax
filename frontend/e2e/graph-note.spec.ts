/**
 * What is said about a drawing and done to its view: the counts, the hint, the legend, the types of
 * relationships, zoom and pan. A stand-in for the database server gives the results. What is on the
 * canvas is read from the pixels of a screenshot.
 */
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { type Browser, expect, type Page, test } from '@playwright/test';
import { open, watch } from '../scripts/browser.ts';
import { APP } from '../scripts/outputs.ts';
import { editor, paste } from './editor-page.ts';
import { staticServer } from './static-server.ts';

const DB = '00000000000000000000000000001234';
const node = (id: string, labels = ['Person']) => ({
  $grax: 'node',
  v: { db: DB, id, labels, props: {} },
});
const edge = (id: string, src: string, dst: string, type = 'KNOWS') => ({
  $grax: 'edge',
  v: { db: DB, id, type, src, dst, props: {} },
});
const path = (nodes: string[], edges: string[]) => ({ $grax: 'path', v: { db: DB, nodes, edges } });
const many = (count: number) => Array.from({ length: count }, (_, at) => node(`${at + 1}`));

/** The rows of each statement a case may run; one column. */
const RESULTS: Record<string, unknown[]> = {
  full: many(1_000),
  over: [...many(1_001), edge('1', '1', '1001')],
  paths: [path(['1', '2'], ['7777'])],
  pathsAndNode: [path(['1', '2'], ['7']), node('1')],
  labels: [
    node('1'),
    node('2'),
    node('3', ['Pet']),
    node('4', ['City']),
    node('5', []),
    edge('8', '1', '9'),
  ],
  two: [[node('1'), node('2', ['City'])], edge('5', '1', '2', 'MAINTAINS_SOME')],
  // A type longer than the line is in a narrow window.
  long: [[node('1'), node('2', ['City'])], edge('5', '1', '2', 'W'.repeat(40))],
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
const app = test.extend<{ app: undefined }>({
  app: async ({ page }, use) => {
    const database = await standIn();
    const server = await staticServer(APP, database.origin);
    try {
      const { load, settled } = await watch(page.context(), server.origin);
      await page.emulateMedia({ colorScheme: 'light' });
      await open(page, server.origin, load.errors);
      await use(undefined);
      await settled();
      expect([server.violations, load.errors]).toEqual([[], []]);
    } finally {
      database.close();
      await server.close();
    }
  },
});

const card = (page: Page) => page.getByRole('article').first();
const stage = (page: Page) => card(page).locator('.graph-stage');
const picture = (page: Page) => card(page).getByRole('img', { name: /^Graph of/ });
const legend = (page: Page) =>
  card(page)
    .getByRole('list', { name: /^Labels/ })
    .locator('li');
const button = (page: Page, name: string) =>
  card(page).getByRole('button', { name: new RegExp(`^${name}: result`) });

/** Run, and waited for until its drawing is there and holds still. */
async function drawn(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
  await expect(picture(page)).toBeVisible();
  await expect(card(page).locator('.graph-says')).toHaveCount(0);
}

/** A colour that nothing else on the canvas is near: for the types, set before the drawing. */
const MARK = '#c000c0';
const marked = (page: Page) =>
  page.evaluate((colour) => document.documentElement.style.setProperty('--text-2', colour), MARK);
const token = (page: Page, name: string) =>
  page.evaluate(
    (property) => getComputedStyle(document.documentElement).getPropertyValue(property).trim(),
    name,
  );

/** The number of pixels of the colour in the drawing, and their middle. Decoded on a page of its own. */
async function seen(browser: Browser, page: Page, colour: string) {
  const image = await stage(page).screenshot({ scale: 'css' });
  const decoder = await browser.newPage();
  try {
    return await decoder.evaluate(
      async ({ encoded, colour }) => {
        const bytes = Uint8Array.from(atob(encoded), (one) => one.charCodeAt(0));
        const bitmap = await createImageBitmap(new Blob([bytes]));
        const canvas = new OffscreenCanvas(bitmap.width, bitmap.height);
        const context = canvas.getContext('2d') as OffscreenCanvasRenderingContext2D;
        context.drawImage(bitmap, 0, 0);
        const { data } = context.getImageData(0, 0, bitmap.width, bitmap.height);
        const wanted = [1, 3, 5].map((at) => Number.parseInt(colour.slice(at, at + 2), 16));
        let [count, x, y] = [0, 0, 0];
        for (let at = 0; at < data.length; at += 4) {
          if (wanted.some((part, index) => Math.abs((data[at + index] ?? 0) - part) > 24)) continue;
          // Not the edge of the drawing, where the focus ring is, which is a node's colour.
          const [column, row] = [(at / 4) % bitmap.width, Math.floor(at / 4 / bitmap.width)];
          if (Math.min(column, row, bitmap.width - column, bitmap.height - row) < 5) continue;
          count++;
          x += column;
          y += row;
        }
        return { count, x: x / count, y: y / count, width: bitmap.width, height: bitmap.height };
      },
      { encoded: image.toString('base64'), colour },
    );
  } finally {
    await decoder.close();
  }
}

app('the counts are said one beyond the limit, and not at it', async ({ page, app: _ }) => {
  await drawn(page, 'full');
  await expect(picture(page)).toHaveAccessibleName(/^Graph of 1,000 nodes/);
  await expect(card(page).locator('.graph-note')).toHaveCount(0);
  await drawn(page, 'over');
  await expect(picture(page)).toHaveAccessibleName(/^Graph of 1,000 nodes and 0 relationships/);
  await expect(card(page).locator('.graph-note')).toHaveText(
    'Drawn: 1,000 of 1,001 nodes and 0 of 1 relationship. The Table view holds all of them.',
  );
});

app('paths with no whole node have a hint, and their ids', async ({ page, browser, app: _ }) => {
  await marked(page);
  await drawn(page, 'paths');
  await expect(card(page).locator('.graph-hint')).toHaveText(
    'This result has paths but none of their nodes. Return the nodes too, to see their labels and names.',
  );
  await expect(legend(page)).toHaveText(['Id only 2']);
  // The id of the edge, along its line.
  await expect.poll(async () => (await seen(browser, page, MARK)).count).toBeGreaterThan(5);
  await drawn(page, 'pathsAndNode');
  await expect(card(page).locator('.graph-hint')).toHaveCount(0);
});

app('the legend names each label, with a sign of its own', async ({ page, app: _ }) => {
  await drawn(page, 'labels');
  await expect(legend(page)).toHaveText([
    'Pe Person 2',
    'P2 Pet 1',
    'Ci City 1',
    'No label 1',
    'Id only 1',
  ]);
  // Each swatch in the colour its nodes are drawn in.
  const colours = await legend(page)
    .locator('.graph-swatch')
    .evaluateAll((all) => all.map((each) => getComputedStyle(each).backgroundColor));
  const tokens = await Promise.all([1, 2, 3, 0].map((at) => token(page, `--graph-n${at}`)));
  const rgb = (hex: string) =>
    `rgb(${[1, 3, 5].map((at) => Number.parseInt(hex.slice(at, at + 2), 16)).join(', ')})`;
  expect(colours.slice(0, 4)).toEqual(tokens.map(rgb));
});

app(
  'a type is on its line where it fits, and not where it does not',
  async ({ page, browser, app: _ }) => {
    await marked(page);
    await drawn(page, 'long');
    const type = async () => (await seen(browser, page, MARK)).count;
    // In a wide window the line is longer than the text; in a narrow one shorter, and no part of
    // the type is shown. The camera stays, so that the captions of the nodes do.
    await expect.poll(type).toBeGreaterThan(30);
    await page.setViewportSize({ width: 480, height: 800 });
    await expect.poll(type).toBe(0);
    await page.setViewportSize({ width: 1280, height: 720 });
    await expect.poll(type).toBeGreaterThan(30);
  },
);

/** Where the two nodes are, and how far apart. */
async function nodes(browser: Browser, page: Page) {
  const one = await seen(browser, page, await token(page, '--graph-n1'));
  const two = await seen(browser, page, await token(page, '--graph-n2'));
  return { one, apart: Math.hypot(two.x - one.x, two.y - one.y) };
}

app('the buttons zoom, fit and move the drawing', async ({ page, browser, app: _ }) => {
  await drawn(page, 'two');
  const fitted = await nodes(browser, page);
  /** How far apart the nodes are, against the fitted drawing: sizes on screen stay. */
  const ratio = async () => (await nodes(browser, page)).apart / fitted.apart;
  await button(page, 'Zoom out').click();
  await expect.poll(ratio).toBeCloseTo(1 / 1.5, 1);
  await button(page, 'Zoom in').click();
  await expect.poll(ratio).toBeCloseTo(1, 1);
  await button(page, 'Zoom out').click();
  await button(page, 'Zoom out').click();
  await expect.poll(ratio).toBeCloseTo(1 / 1.5 ** 2, 1);

  // The view moves the way named, so what is drawn moves the other way, by a fifth. Zoomed out,
  // so that no node leaves the drawing.
  const { one: start } = await nodes(browser, page);
  const { width, height } = start;
  for (const [name, x, y] of [
    ['Move right', -width / 5, 0],
    ['Move left', 0, 0],
    ['Move down', 0, -height / 5],
    ['Move up', 0, 0],
  ] as const) {
    await button(page, name).click();
    await expect
      .poll(async () => {
        const { one } = await nodes(browser, page);
        return Math.hypot(one.x - start.x - x, one.y - start.y - y);
      }, name)
      .toBeLessThan(6);
  }
  await button(page, 'Fit').click();
  await expect.poll(ratio).toBeCloseTo(1, 1);

  // Let go, they are there and do nothing.
  await stage(page)
    .locator('canvas')
    .evaluateAll((all) => {
      for (const canvas of all as HTMLCanvasElement[]) {
        canvas.getContext('webgl2')?.getExtension('WEBGL_lose_context')?.loseContext();
      }
    });
  await expect(button(page, 'Zoom in')).toHaveAttribute('aria-disabled', 'true');
});

app('keys work on the focused drawing alone', async ({ page, browser, app: _ }) => {
  await drawn(page, 'two');
  const fitted = await nodes(browser, page);
  await button(page, 'Zoom out').click();
  await button(page, 'Zoom out').click();
  await expect
    .poll(async () => (await nodes(browser, page)).apart / fitted.apart)
    .toBeCloseTo(1 / 1.5 ** 2, 1);
  const start = await nodes(browser, page);
  const now = async () => {
    const { one, apart } = await nodes(browser, page);
    return { x: one.x - start.one.x, y: one.y - start.one.y, ratio: apart / start.apart };
  };
  /** Whether the last key was kept from the page. */
  await page.evaluate(() => {
    addEventListener('keydown', (event) => {
      Object.assign(window, { taken: event.defaultPrevented });
    });
  });
  const press = async (key: string) => {
    await page.keyboard.press(key);
    return page.evaluate(() => (window as never as { taken: boolean }).taken);
  };

  // '0' fits, which is 2.25 times what two zooms out leave.
  await stage(page).focus();
  expect(await press('+')).toBe(true);
  await expect.poll(async () => (await now()).ratio).toBeCloseTo(1.5, 1);
  expect(await press('-')).toBe(true);
  await expect.poll(async () => (await now()).ratio).toBeCloseTo(1, 1);
  expect(await press('0')).toBe(true);
  await expect.poll(async () => (await now()).ratio).toBeCloseTo(2.25, 1);
  await press('-');
  await press('-');
  await expect.poll(async () => (await now()).ratio).toBeCloseTo(1, 1);
  const { width, height } = start.one;
  for (const [key, x, y] of [
    ['ArrowRight', -width / 5, 0],
    ['ArrowLeft', 0, 0],
    ['ArrowDown', 0, -height / 5],
    ['ArrowUp', 0, 0],
  ] as const) {
    expect(await press(key), key).toBe(true);
    await expect
      .poll(async () => {
        const moved = await now();
        return Math.hypot(moved.x - x, moved.y - y);
      }, key)
      .toBeLessThan(6);
  }

  // With a modifier they are the browser's, as are keys that mean nothing here.
  for (const key of ['Control+-', 'Meta+0', 'Alt+ArrowLeft', 'a']) {
    expect(await press(key), key).toBe(false);
  }
  // Away from the drawing nothing is taken.
  await button(page, 'Fit').focus();
  for (const key of ['+', 'ArrowDown']) expect(await press(key), key).toBe(false);
  await expect.poll(async () => (await now()).ratio).toBeCloseTo(1, 1);
  await expect.poll(async () => Math.abs((await now()).y)).toBeLessThan(3);
});
