/**
 * The application with a stand-in for the database server, and where the circles of a drawing are:
 * read from the pixels of a screenshot.
 */
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { expect, type Page, test } from '@playwright/test';
import { open, watch } from '../scripts/browser.ts';
import { APP } from '../scripts/outputs.ts';
import { editor, paste } from './editor-page.ts';
import { staticServer } from './static-server.ts';

const DB = '00000000000000000000000000001234';
const node = (id: string, label: string, name: string) => ({
  $grax: 'node',
  v: { db: DB, id, labels: [label], props: { name } },
});
const edge = (id: string, src: string, dst: string) => ({
  $grax: 'edge',
  v: { db: DB, id, type: 'KNOWS', src, dst, props: {} },
});

/** One node of each of three labels, in a chain; one column. */
const RESULTS: Record<string, unknown[]> = {
  scalar: [1],
  three: [
    [node('1', 'Person', 'Ada'), node('2', 'City', 'Turin'), node('3', 'Pet', 'Rex')],
    edge('5', '1', '2'),
    edge('6', '2', '3'),
  ],
};
/** The token of each node's colour: the labels get theirs in this order. */
const TOKENS = { Ada: '--graph-n1', Turin: '--graph-n3', Rex: '--graph-n2' };
export type Name = keyof typeof TOKENS;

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
  app: async ({ page }, use) => {
    const database = await standIn();
    const server = await staticServer(APP, database.origin);
    try {
      const { load, settled } = await watch(page.context(), server.origin);
      await page.emulateMedia({ colorScheme: 'light', reducedMotion: 'reduce' });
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

export const card = (page: Page) => page.getByRole('article').first();
export const stage = (page: Page) => card(page).locator('.graph-stage');
export const button = (page: Page, name: string) =>
  card(page).getByRole('button', { name: new RegExp(`^${name}: result`) });
/** What the panel says is chosen. */
export const heading = (page: Page) => card(page).locator('.graph-panel h3');

/** The drawing is there and holds still. */
export async function still(page: Page) {
  await expect(card(page).getByRole('img', { name: /^Graph of/ })).toBeVisible();
  await expect(card(page).locator('.graph-says')).toHaveCount(0);
}

export async function drawn(page: Page, statement = 'three') {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
  await still(page);
  await stage(page).scrollIntoViewIfNeeded();
}

export type Point = { x: number; y: number };

/**
 * The middle of each node's circle, in the drawing's own pixels, `undefined` for one not in sight.
 * It is the largest patch of its colour, decoded on a page of its own.
 */
export async function circles(page: Page): Promise<Record<Name, Point | undefined>> {
  const image = await stage(page).screenshot({ scale: 'css' });
  const colours = await page.evaluate(
    (names) =>
      names.map((name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim()),
    Object.values(TOKENS),
  );
  const decoder = await page.context().browser()?.newPage();
  if (!decoder) throw new Error('no browser');
  try {
    const found = await decoder.evaluate(
      async ({ encoded, colours, blank }) => {
        const bytes = Uint8Array.from(atob(encoded), (one) => one.charCodeAt(0));
        const bitmap = await createImageBitmap(new Blob([bytes]));
        const { width, height } = bitmap;
        const context = new OffscreenCanvas(width, height).getContext(
          '2d',
        ) as OffscreenCanvasRenderingContext2D;
        context.drawImage(bitmap, 0, 0);
        const { data } = context.getImageData(0, 0, width, height);
        return colours.map((colour) => {
          const wanted = [1, 3, 5].map((at) => Number.parseInt(colour.slice(at, at + 2), 16));
          // Its own colour, or that of a node away from the chosen one: nearer the canvas.
          const [red, green, blue] = wanted as [number, number, number];
          const dimmed = [red, green, blue].map(
            (part, i) => part + 0.45 * ((blank[i] ?? 0) - part),
          );
          const is = (x: number, y: number) =>
            [wanted, dimmed].some((one) =>
              one.every((part, i) => Math.abs((data[(y * width + x) * 4 + i] ?? 0) - part) <= 12),
            );
          const seen = new Uint8Array(width * height);
          // Less than this is a swatch, or the edge of another thing.
          let best = { size: 400, at: undefined as { x: number; y: number } | undefined };
          // Clear of the drawing's edge, where the focus ring is, which is a node's colour.
          for (let y = 5; y < height - 5; y++) {
            for (let x = 5; x < width - 5; x++) {
              const open = [[x, y] as const];
              let [left, right, top, bottom, size] = [x, x, y, y, 0];
              for (let next = open.pop(); next; next = open.pop()) {
                const [a, b] = next;
                if (a < 5 || b < 5 || a >= width - 5 || b >= height - 5) continue;
                if (seen[b * width + a] || !is(a, b)) continue;
                seen[b * width + a] = 1;
                size++;
                [left, right] = [Math.min(left, a), Math.max(right, a)];
                [top, bottom] = [Math.min(top, b), Math.max(bottom, b)];
                open.push([a + 1, b], [a - 1, b], [a, b + 1], [a, b - 1]);
              }
              // By the patch's box, which the name written in it does not move.
              if (size > best.size)
                best = { size, at: { x: (left + right) / 2, y: (top + bottom) / 2 } };
            }
          }
          return best.at;
        });
      },
      { encoded: image.toString('base64'), colours, blank: [250, 251, 252] },
    );
    const [Ada, Turin, Rex] = found;
    return { Ada, Turin, Rex };
  } finally {
    await decoder.close();
  }
}

/** All three, which are to be in sight. */
export async function all(page: Page): Promise<Record<Name, Point>> {
  const found = await circles(page);
  for (const [name, at] of Object.entries(found)) expect(at, name).toBeDefined();
  return found as Record<Name, Point>;
}

/** Whether a circle is at this place, within two pixels. */
export async function isAt(page: Page, name: Name, at: Point) {
  await expect
    .poll(async () => {
      const here = (await circles(page))[name];
      return here ? Math.hypot(here.x - at.x, here.y - at.y) : Number.POSITIVE_INFINITY;
    }, name)
    .toBeLessThan(2.5);
}

/** A place of the drawing as one of the window. */
export async function inWindow(page: Page, at: Point): Promise<Point> {
  const box = await stage(page).boundingBox();
  if (!box) throw new Error('no drawing');
  return { x: box.x + at.x, y: box.y + at.y };
}

/** Takes the node by the mouse and moves it by this much; the button stays down. */
export async function take(page: Page, name: Name, by: Point): Promise<Point> {
  const from = await inWindow(page, (await all(page))[name]);
  await page.mouse.move(from.x, from.y);
  await page.mouse.down();
  await page.mouse.move(from.x + by.x, from.y + by.y, { steps: 4 });
  return { x: from.x + by.x, y: from.y + by.y };
}
