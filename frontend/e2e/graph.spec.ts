/**
 * A result as a drawing, with a stand-in for the database server that gives the results a case
 * needs. What is drawn is read from the pixels of a screenshot and from the drawing's name.
 */
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { type Browser, expect, type Page, test } from '@playwright/test';
import { open, watch } from '../scripts/browser.ts';
import { APP } from '../scripts/outputs.ts';
import { editor, paste } from './editor-page.ts';
import { staticServer } from './static-server.ts';

const DB = '00000000000000000000000000001234';
const node = (id: string, labels: string[] = ['Person'], name?: string) => ({
  $grax: 'node',
  v: { db: DB, id, labels, props: name === undefined ? {} : { name } },
});
const edge = (id: string, src: string, dst: string) => ({
  $grax: 'edge',
  v: { db: DB, id, type: 'KNOWS', src, dst, props: {} },
});
const path = (nodes: string[], edges: string[]) => ({ $grax: 'path', v: { db: DB, nodes, edges } });

/** The rows of each statement a case may run; one column. */
const RESULTS: Record<string, unknown[]> = {
  scalar: [1],
  one: [node('1')],
  two: [[node('1', ['Person']), node('2', ['City'])], edge('5', '1', '2')],
  paths: [path(['1', '2'], ['7'])],
  mixed: [[node('1', ['Person'], 'Ada'), edge('5', '1', '2')]],
  opposite: [[node('1'), node('2'), edge('5', '1', '2'), edge('6', '2', '1')]],
  parallel: [[node('1'), node('2'), edge('5', '1', '2'), edge('6', '1', '2'), edge('7', '1', '1')]],
  many: Array.from({ length: 200 }, (_, at) => node(`${at + 1}`)),
};

/** Stands in for the database server. A statement that begins `held ` is left open until released. */
async function standIn() {
  let release = () => {};
  const server = createServer(async (incoming, answer) => {
    const parts: Buffer[] = [];
    for await (const part of incoming) parts.push(part as Buffer);
    if (incoming.url !== '/query') {
      answer.writeHead(200, { 'content-type': 'application/json' });
      answer.end('{"format_version":3,"labels":[],"relationship_types":[],"property_keys":[]}');
      return;
    }
    const { statement, query_handle: handle } = JSON.parse(Buffer.concat(parts).toString());
    const held = statement.startsWith('held ');
    const rows = RESULTS[held ? statement.slice(5) : statement] ?? [];
    const line = (record: unknown) => `${JSON.stringify(record)}\n`;
    answer.writeHead(200, { 'content-type': 'application/x-ndjson' });
    answer.write(line({ kind: 'header', format_version: 3, columns: ['n'] }));
    for (const row of rows) answer.write(line({ kind: 'row', values: [row] }));
    const end = () =>
      answer.end(
        line({
          kind: 'terminal',
          format_version: 3,
          handle,
          effective_deadline: null,
          body: { kind: 'clean', stats: { rows_returned: rows.length } },
        }),
      );
    if (held) release = end;
    else end();
  });
  await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));
  return {
    origin: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    release: () => release(),
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
}

interface Served {
  server: Awaited<ReturnType<typeof staticServer>>;
  release: () => void;
}

/** The application, loaded; every case ends with no violation and no error. */
const app = test.extend<{ app: Served }>({
  app: async ({ page }, use) => {
    const database = await standIn();
    const server = await staticServer(APP, database.origin);
    try {
      const { load, settled } = await watch(page.context(), server.origin);
      await open(page, server.origin, load.errors);
      await use({ server, release: database.release });
      await settled();
      expect([server.violations, load.errors]).toEqual([[], []]);
    } finally {
      database.close();
      await server.close();
    }
  },
});

const newest = (page: Page) => page.getByRole('article').first();
const stage = (page: Page) => newest(page).locator('.graph-stage');
const tab = (page: Page, name: string) => newest(page).getByRole('tab', { name });

async function run(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
}
/** Run, and waited for until its drawing is there and holds still. */
async function drawnOf(page: Page, statement?: string) {
  if (statement) await run(page, statement);
  else await tab(page, 'Graph').click();
  await expect(newest(page).getByRole('img', { name: /^Graph of/ })).toBeVisible();
  await expect(newest(page).locator('.graph-says')).toHaveCount(0);
}

type Point = { x: number; y: number };
type Colour = [number, number, number];
type Shot = { width: number; height: number; data: number[] };

/** Decodes on a page of its own, which has no policy. */
async function screenshot(browser: Browser, page: Page): Promise<Shot> {
  const image = await stage(page).screenshot({ scale: 'css' });
  const decoder = await browser.newPage();
  try {
    return await decoder.evaluate(async (encoded) => {
      const bytes = Uint8Array.from(atob(encoded), (one) => one.charCodeAt(0));
      const bitmap = await createImageBitmap(new Blob([bytes]));
      const canvas = new OffscreenCanvas(bitmap.width, bitmap.height);
      const context = canvas.getContext('2d') as OffscreenCanvasRenderingContext2D;
      context.drawImage(bitmap, 0, 0);
      const { data } = context.getImageData(0, 0, bitmap.width, bitmap.height);
      return { width: bitmap.width, height: bitmap.height, data: Array.from(data) };
    }, image.toString('base64'));
  } finally {
    await decoder.close();
  }
}

/** A token of the page's sheet, as parts. */
async function token(page: Page, name: string): Promise<Colour> {
  const hex = await page.evaluate(
    (property) => getComputedStyle(document.documentElement).getPropertyValue(property).trim(),
    name,
  );
  expect(hex, name).toMatch(/^#([0-9a-f]{3}){1,2}$/);
  if (hex.length === 4)
    return [...hex.slice(1)].map((one) => Number.parseInt(one + one, 16)) as Colour;
  return [1, 3, 5].map((at) => Number.parseInt(hex.slice(at, at + 2), 16)) as Colour;
}

function is({ width, height, data }: Shot, { x, y }: Point, colour: Colour, within = 24): boolean {
  if (x < 0 || y < 0 || x >= width || y >= height) return false;
  const at = (Math.round(y) * width + Math.round(x)) * 4;
  return colour.every((part, index) => Math.abs((data[at + index] ?? -999) - part) <= within);
}

/** The middle and size of each patch of the colour that holds more than a label's stroke would. */
function patches(shot: Shot, colour: Colour, least = 60, within = 24) {
  const seen = new Set<number>();
  const found: (Point & { size: number })[] = [];
  for (let y = 0; y < shot.height; y++) {
    for (let x = 0; x < shot.width; x++) {
      const open = [{ x, y }];
      let [sumX, sumY, size] = [0, 0, 0];
      for (let next = open.pop(); next; next = open.pop()) {
        const key = next.y * shot.width + next.x;
        if (seen.has(key) || !is(shot, next, colour, within)) continue;
        seen.add(key);
        sumX += next.x;
        sumY += next.y;
        size++;
        for (const [dx, dy] of [
          [1, 0],
          [-1, 0],
          [0, 1],
          [0, -1],
        ] as const) {
          open.push({ x: next.x + dx, y: next.y + dy });
        }
      }
      if (size >= least) found.push({ x: sumX / size, y: sumY / size, size });
    }
  }
  return found.sort((a, b) => b.size - a.size);
}

/** The points across the line from `a` to `b`, at this share of the way. */
function across(a: Point, b: Point, share: number, reach: number): Point[] {
  const length = Math.hypot(b.x - a.x, b.y - a.y);
  const [ux, uy] = [(b.x - a.x) / length, (b.y - a.y) / length];
  return Array.from({ length: reach * 4 + 1 }, (_, at) => {
    const off = at / 2 - reach;
    return { x: a.x + (b.x - a.x) * share - uy * off, y: a.y + (b.y - a.y) * share + ux * off };
  });
}
/** Where along a line it is read across: clear of the type in its middle. */
const AT = 0.2;
/**
 * A thin line is blurred over two pixels, faint where it lies between them: whatever is not the
 * canvas is a line, so `colour` is the canvas's.
 */
const inked = (shot: Shot, point: Point, colour: Colour) => !is(shot, point, colour, 8);
const runs = (shot: Shot, points: Point[], colour: Colour) => {
  const on = points.map((point) => inked(shot, point, colour));
  return on.filter((one, at) => one && !on[at - 1]).length;
};
/** A node's radius at the first fit. */
const NODE = 28;
/**
 * The widest the line from `a` to `b` is near `b`, clear of the node, in half pixels: the longest
 * unbroken run across it, so that a label beside the line is not counted with it.
 */
function widest(shot: Shot, a: Point, b: Point, colour: Colour): number {
  const length = Math.hypot(b.x - a.x, b.y - a.y);
  const runsAt = Array.from({ length: 16 }, (_, at) => {
    let [run, most] = [0, 0];
    for (const point of across(a, b, (length - NODE - 1 - at) / length, 7)) {
      run = inked(shot, point, colour) ? run + 1 : 0;
      most = Math.max(most, run);
    }
    return most;
  });
  return Math.max(...runsAt);
}

app('one node is at the centre in its label colour', async ({ page, browser, app: _ }) => {
  await drawnOf(page, 'one');
  await expect(tab(page, 'Graph')).toHaveAttribute('aria-selected', 'true');
  await expect(newest(page).getByRole('img')).toHaveAccessibleName(
    'Graph of 1 node and 0 relationships. The Table view holds the same information.',
  );
  const shot = await screenshot(browser, page);
  const centre = { x: shot.width / 2, y: shot.height / 2 };
  const [node] = patches(shot, await token(page, '--graph-n1'));
  if (!node) throw new Error('the node is not drawn');
  // Of the room that the controls over the drawing leave, so a little off the box's own middle.
  expect(Math.hypot(node.x - centre.x, node.y - centre.y)).toBeLessThan(40);
  expect(is(shot, { x: 5, y: 5 }, await token(page, '--graph-canvas'), 3), 'canvas').toBe(true);
});

app('two nodes are arranged, fitted and joined by an arrow', async ({ page, browser, app: _ }) => {
  const workers: string[] = [];
  page.on('worker', (worker) => workers.push(worker.url()));
  await drawnOf(page, 'two');
  expect(workers.filter((url) => /\/layout\.worker-[^/]*\.js$/.test(url))).toHaveLength(1);
  const shot = await screenshot(browser, page);
  const [first] = patches(shot, await token(page, '--graph-n1'));
  const [second] = patches(shot, await token(page, '--graph-n3'));
  if (!first || !second) throw new Error('a label colour is not drawn');
  // Fitted after the layout has moved them apart: each in the drawing, and well away.
  expect(Math.hypot(second.x - first.x, second.y - first.y)).toBeGreaterThan(150);
  const line = await token(page, '--graph-canvas');
  expect(runs(shot, across(first, second, AT, 30), line), 'edge').toBe(1);
  expect(widest(shot, first, second, line), 'head at the target').toBeGreaterThan(6);
  expect(widest(shot, second, first, line), 'none at the source').toBeLessThan(6);
  // Where the layout had got to is kept: drawn again, it is not arranged again.
  await tab(page, 'Table').click();
  await drawnOf(page);
  expect(workers.filter((url) => /\/layout\.worker-[^/]*\.js$/.test(url))).toHaveLength(1);
});

app(
  'a layout that spreads the nodes leaves all of them in view',
  async ({ page, browser, app: _ }) => {
    await drawnOf(page, 'many');
    const shot = await screenshot(browser, page);
    const colour = await token(page, '--graph-n1');
    const at: Point[] = [];
    for (let y = 0; y < shot.height; y++) {
      for (let x = 0; x < shot.width; x++) if (is(shot, { x, y }, colour)) at.push({ x, y });
    }
    const span = (values: number[]) => [Math.min(...values), Math.max(...values)] as const;
    const [left, right] = span(at.map(({ x }) => x));
    const [top, bottom] = span(at.map(({ y }) => y));
    // Clear of every side, and using the room there is.
    expect(Math.min(left, top, shot.width - right, shot.height - bottom)).toBeGreaterThan(15);
    expect(bottom - top).toBeGreaterThan(shot.height * 0.6);
  },
);

/** The middles of the dashed circles: what is written over the drawing in the ring's colour. */
async function rings(page: Page): Promise<Point[]> {
  const colour = await token(page, '--control');
  return stage(page)
    .locator('canvas.graph-marks')
    .evaluate((element, wanted) => {
      const sheet = element as HTMLCanvasElement;
      const context = sheet.getContext('2d') as CanvasRenderingContext2D;
      const { data, width } = context.getImageData(0, 0, sheet.width, sheet.height);
      const dots = sheet.width / sheet.clientWidth;
      const at: { x: number; y: number }[] = [];
      for (let index = 0; index < data.length; index += 4) {
        const near = wanted.every((part, i) => Math.abs((data[index + i] ?? 0) - part) <= 24);
        if (near && (data[index + 3] ?? 0) > 100)
          at.push({ x: ((index / 4) % width) / dots, y: Math.floor(index / 4 / width) / dots });
      }
      // Two circles side by side: each is its half of what is found.
      const xs = at.map(({ x }) => x);
      const middle = (Math.min(...xs) + Math.max(...xs)) / 2;
      return [at.filter(({ x }) => x < middle), at.filter(({ x }) => x >= middle)]
        .filter((half) => half.length > 20)
        .map((half) => {
          const x = half.map((each) => each.x);
          const y = half.map((each) => each.y);
          return {
            x: (Math.min(...x) + Math.max(...x)) / 2,
            y: (Math.min(...y) + Math.max(...y)) / 2,
          };
        });
    }, colour);
}

app('a path alone gives hollow placeholders and no head', async ({ page, browser, app: _ }) => {
  await drawnOf(page, 'paths');
  await expect(newest(page).getByRole('img')).toHaveAccessibleName(/^Graph of 2 nodes and 1 rel/);
  const found = await rings(page);
  expect(found, 'two rings').toHaveLength(2);
  const [a, b] = found as [Point, Point];
  const shot = await screenshot(browser, page);
  const canvas = await token(page, '--graph-canvas');
  for (const one of [a, b]) expect(is(shot, { ...one, y: one.y - 18 }, canvas, 8)).toBe(true);
  const line = await token(page, '--graph-canvas');
  expect(runs(shot, across(a, b, AT, 20), line), 'edge').toBe(1);
  expect(widest(shot, a, b, line), 'no head').toBeLessThan(8);
  expect(widest(shot, b, a, line), 'no head').toBeLessThan(8);
});

app('parallel relationships and a loop are each drawn', async ({ page, browser, app: _ }) => {
  await drawnOf(page, 'parallel');
  const shot = await screenshot(browser, page);
  const [a, b] = patches(shot, await token(page, '--graph-n1'));
  if (!a || !b) throw new Error('two nodes are not drawn');
  const line = await token(page, '--graph-canvas');
  expect(runs(shot, across(a, b, AT, 80), line), 'the pair').toBe(2);
  // Around each node, away from where the pair leaves it: only the loop's.
  const [loose = 0, looped = 0] = [a, b]
    .map((at, node) => {
      const other = node === 0 ? b : a;
      const towards = Math.atan2(other.y - at.y, other.x - at.x);
      return Array.from({ length: 72 }, (_, step) => (step * Math.PI) / 36)
        .filter((angle) => Math.cos(angle - towards) < 0.7)
        .flatMap((angle) =>
          Array.from({ length: 30 }, (_, at) => NODE + 4 + at).map((radius) => ({
            x: at.x + radius * Math.cos(angle),
            y: at.y + radius * Math.sin(angle),
          })),
        )
        .filter((point) => inked(shot, point, line)).length;
    })
    .sort((one, two) => one - two);
  expect(looped, 'the loop').toBeGreaterThan(5);
  expect(loose, 'none at the other node').toBe(0);
});

app(
  'a plain wheel zooms and leaves the page, a scroll from outside goes on',
  async ({ page, app: _ }) => {
    await page.setViewportSize({ width: 900, height: 500 });
    await drawnOf(page, 'two');
    await run(page, 'scalar');
    await run(page, 'scalar');
    await run(page, 'scalar');
    const card = page.getByRole('article').nth(3);
    const drawing = card.locator('.graph-stage');
    await drawing.evaluate((element) => element.scrollIntoView({ block: 'center' }));
    await expect(card.getByRole('img', { name: /^Graph of/ })).toBeVisible();
    const scrolled = () =>
      drawing.evaluate((element) => Math.round(element.getBoundingClientRect().top));
    // The middle only: the page's scroll bar is drawn over the edge for a while.
    const image = async () => {
      const at = await drawing.boundingBox();
      if (!at) throw new Error('no drawing');
      const middle = at.y + at.height / 2;
      return page.screenshot({
        clip: { x: at.x + 20, y: middle - 100, width: at.width - 40, height: 200 },
      });
    };
    const box = await drawing.boundingBox();
    const list = await card.boundingBox();
    if (!box || !list) throw new Error('no drawing');
    const inside = { x: box.x + box.width / 2, y: box.y + box.height / 2 };
    // Beside the card: its head may be out of sight.
    const outside = { x: list.x - 6, y: inside.y };
    const session = await page.context().newCDPSession(page);
    /** A wheel at a place and at a time of its own, in seconds. */
    const wheel = (at: { x: number; y: number }, deltaY: number, timestamp: number, deltaX = 0) =>
      session.send('Input.dispatchMouseEvent', {
        type: 'mouseWheel',
        ...at,
        deltaX,
        deltaY,
        timestamp,
      });
    let time = Date.now() / 1000;
    const later = (by = 1) => {
      time += by;
      return time;
    };

    const top = await scrolled();
    // In, out, and far past the limit: the page stays.
    for (const turns of [[-60], [60], Array(30).fill(100)]) {
      const was = await image();
      for (const by of turns) await wheel(inside, by, later());
      await expect.poll(async () => (await image()).equals(was)).toBe(false);
      expect(await scrolled()).toBe(top);
    }
    await wheel(inside, 100, later());
    let left = await image();
    await expect
      .poll(async () => {
        const was = left;
        left = await image();
        return left.equals(was);
      })
      .toBe(true);
    expect(await scrolled()).toBe(top);
    await wheel(inside, 0, later(), 80);
    await expect.poll(async () => (await image()).equals(left), 'sideways').toBe(true);

    // A scroll that began outside goes on over the drawing, until the wheel has rested.
    await wheel(outside, -10, later());
    await expect.poll(scrolled).toBe(top + 10);
    await wheel(inside, -10, later(0.1));
    await expect.poll(scrolled).toBe(top + 20);
    await wheel(inside, 10, later(0.1));
    await expect.poll(scrolled).toBe(top + 10);
    await expect.poll(async () => (await image()).equals(left), 'the drawing is left').toBe(true);
    await wheel(inside, -60, later());
    await expect.poll(async () => (await image()).equals(left)).toBe(false);
    expect(await scrolled()).toBe(top + 10);

    // With no drawing there, the page scrolls.
    await card.getByRole('tab', { name: 'Table' }).click();
    const before = await card.evaluate((element) =>
      Math.round(element.getBoundingClientRect().top),
    );
    await wheel(outside, -20, later());
    await expect
      .poll(() => card.evaluate((element) => Math.round(element.getBoundingClientRect().top)))
      .toBe(before + 20);
  },
);

/** How many pixels about `at`, between these distances from it, are of the colour. */
function about(shot: Shot, at: Point, from: number, to: number, colour: Colour, within: number) {
  let found = 0;
  for (let y = -to; y <= to; y++) {
    for (let x = -to; x <= to; x++) {
      const far = Math.hypot(x, y);
      if (far >= from && far <= to && is(shot, { x: at.x + x, y: at.y + y }, colour, within))
        found++;
    }
  }
  return found;
}

app('a change of theme draws again in its colours', async ({ page, browser, app: _ }) => {
  await page.emulateMedia({ colorScheme: 'light' });
  await drawnOf(page, 'mixed');
  // The two themes' edge colours are too near to tell apart: this one is set over both, after the
  // drawing is made, so that only drawing again shows it.
  await page.evaluate(() => document.documentElement.style.setProperty('--graph-edge', '#c000c0'));
  /** What of the drawing is in the colours that the page has now. */
  const seen = async () => {
    const shot = await screenshot(browser, page);
    const canvas = await token(page, '--graph-canvas');
    const [full] = patches(shot, await token(page, '--graph-n1'));
    if (!full) return { full: false };
    const ink = await token(page, '--graph-i1');
    return {
      canvas: is(shot, { x: 5, y: 5 }, canvas, 3),
      full: true,
      // The name, in its circle.
      caption: about(shot, full, 0, 14, ink, 60) > 4,
      // The line, by the tint of the colour set for it.
      edge: shot.data.some(
        (red, at) =>
          at % 4 === 0 &&
          red - (shot.data[at + 1] as number) > 30 &&
          (shot.data[at + 2] as number) - (shot.data[at + 1] as number) > 30,
      ),
      // The dashed circle of the node that the statement did not return.
      ring: (await rings(page)).length > 0,
    };
  };
  const all = { canvas: true, full: true, caption: true, edge: true, ring: true };
  const light = await token(page, '--graph-n1');
  await page.emulateMedia({ colorScheme: 'dark' });
  expect(await token(page, '--graph-n1')).not.toEqual(light);
  await expect.poll(seen, 'by the system').toEqual(all);
  await page.getByRole('button', { name: 'Use light theme' }).click();
  await expect.poll(seen, 'by choice').toEqual(all);
  expect(await token(page, '--graph-n1')).toEqual(light);
});

app('the wheel zooms about the pointer, in and out', async ({ page, browser, app: _ }) => {
  await drawnOf(page, 'two');
  await stage(page).scrollIntoViewIfNeeded();
  const box = await stage(page).boundingBox();
  if (!box) throw new Error('no drawing');
  /** The two nodes, the one of the first label first. */
  const nodes = async () => {
    const shot = await screenshot(browser, page);
    const [one] = patches(shot, await token(page, '--graph-n1'));
    const [two] = patches(shot, await token(page, '--graph-n3'));
    if (!one || !two) throw new Error('two nodes are not drawn');
    return { one, two, apart: Math.hypot(two.x - one.x, two.y - one.y) };
  };
  const before = await nodes();
  // Well off the middle: on a node.
  await page.mouse.move(box.x + before.one.x, box.y + before.one.y);
  const turn = async (by: number) => {
    await page.mouse.wheel(0, by);
  };
  const stays = ({ one }: { one: Point }) =>
    expect(Math.hypot(one.x - before.one.x, one.y - before.one.y)).toBeLessThan(4);

  await turn(60);
  await expect.poll(async () => (await nodes()).apart / before.apart, 'out').toBeLessThan(0.85);
  stays(await nodes());
  await turn(-60);
  await expect
    .poll(async () => Math.abs((await nodes()).apart / before.apart - 1), 'and in again')
    .toBeLessThan(0.03);
  stays(await nodes());
});

app('a drawing follows its box when a drawer narrows it', async ({ page, browser, app: _ }) => {
  await page.setViewportSize({ width: 1050, height: 800 });
  await drawnOf(page, 'two');
  const width = async () => (await stage(page).boundingBox())?.width ?? 0;
  const wide = await width();
  /** Whether both nodes are in the box, and how much of its width lies between them. */
  const nodes = async () => {
    const shot = await screenshot(browser, page);
    const [one] = patches(shot, await token(page, '--graph-n1'));
    const [two] = patches(shot, await token(page, '--graph-n3'));
    if (!one || !two) return { in: false, spread: 0 };
    const inside = [one, two].every(
      ({ x, y }) => x > 15 && y > 15 && x < shot.width - 15 && y < shot.height - 15,
    );
    return { in: inside, spread: Math.abs(two.x - one.x) / shot.width };
  };
  const spread = (await nodes()).spread;
  const opener = page.getByRole('button', { name: 'Schema', exact: true });
  await opener.click();
  await expect.poll(width).toBeLessThan(wide - 60);
  await expect.poll(async () => (await nodes()).in, 'narrowed').toBe(true);
  await opener.click();
  await expect.poll(width).toBe(wide);
  await expect.poll(async () => (await nodes()).spread, 'filled again').toBeCloseTo(spread, 2);
});

app('relationships that run both ways are both drawn', async ({ page, browser, app: _ }) => {
  await drawnOf(page, 'opposite');
  const shot = await screenshot(browser, page);
  const [a, b] = patches(shot, await token(page, '--graph-n1'));
  if (!a || !b) throw new Error('two nodes are not drawn');
  const line = await token(page, '--graph-canvas');
  expect(runs(shot, across(a, b, AT, 80), line), 'two lines').toBe(2);
});

app('the library is asked for only by a drawing', async ({ page, app: { server } }) => {
  // By a message that each of the two libraries holds, and that the page's own code does not.
  const asked = (mark: string) =>
    server.log.filter(({ path }) => server.files.get(path)?.includes(mark)).length;
  const marks = ['Sigma:', 'Graph.addNode'];
  for (const mark of marks) {
    expect(
      [...server.files.values()].some((body) => body.includes(mark)),
      mark,
    ).toBe(true);
  }
  await run(page, 'scalar');
  await expect(newest(page).getByRole('heading')).toHaveText('Complete');
  await expect(tab(page, 'Table')).toHaveAttribute('aria-selected', 'true');
  await expect(tab(page, 'Graph')).toHaveCount(0);
  expect(marks.map(asked)).toEqual([0, 0]);
  await drawnOf(page, 'one');
  for (const mark of marks) expect(asked(mark), mark).toBeGreaterThan(0);
});

app('the wait is on screen before anything is built', async ({ page, app: _ }) => {
  // The library is loaded by now, so that only the wait itself can leave a frame for the sentence.
  await drawnOf(page, 'two');
  await page.evaluate(() => {
    const seen = { waited: false };
    Object.assign(window, { seen });
    const look = () => {
      const card = document.querySelector('article');
      const says = card?.querySelector('.graph-says')?.textContent;
      if (says === 'Preparing the drawing.' && !card?.querySelector('canvas')) {
        seen.waited = true;
      }
      requestAnimationFrame(look);
    };
    look();
  });
  await drawnOf(page, 'one');
  expect(await page.evaluate(() => (window as never as { seen: object }).seen)).toEqual({
    waited: true,
  });
});

app('without WebGL 2 it says so, and the table is there', async ({ page, app: _ }) => {
  await page.evaluate(() => {
    const original = HTMLCanvasElement.prototype.getContext;
    HTMLCanvasElement.prototype.getContext = function (this: HTMLCanvasElement, ...args) {
      return args[0] === 'webgl2' ? null : original.apply(this, args);
    } as typeof original;
  });
  await run(page, 'one');
  await expect(newest(page).locator('.graph')).toHaveText(
    'The drawing is not available: this browser gives the page no WebGL 2. The Table view holds the same information.',
  );
  await expect(newest(page).locator('canvas')).toHaveCount(0);
  await tab(page, 'Table').click();
  await expect(newest(page).getByRole('tabpanel')).toContainText('Person');
});

app('a drawing that cannot be made is said', async ({ page, app: _ }) => {
  // The probe's canvas is in no page; the drawing's is, and gets no context.
  await page.evaluate(() => {
    const original = HTMLCanvasElement.prototype.getContext;
    HTMLCanvasElement.prototype.getContext = function (this: HTMLCanvasElement, ...args) {
      return args[0] === 'webgl2' && this.isConnected ? null : original.apply(this, args);
    } as typeof original;
  });
  await run(page, 'one');
  await expect(newest(page).locator('.graph')).toHaveText(
    'The drawing could not be made. The Table view holds the same information.',
  );
});

app('a context that is taken away is said, and not taken back', async ({ page, app: _ }) => {
  await drawnOf(page, 'one');
  await stage(page)
    .locator('canvas')
    .evaluateAll((all) => {
      for (const canvas of all as HTMLCanvasElement[]) {
        canvas.getContext('webgl2')?.getExtension('WEBGL_lose_context')?.loseContext();
      }
    });
  await expect(newest(page).locator('.graph-rest p')).toHaveText(
    'The drawing was lost: the browser took back its graphics context. The Table view holds the same information.',
  );
  await expect(newest(page).locator('canvas')).toHaveCount(0);
});

app('a layout that cannot start leaves the drawing and says so', async ({ page, app: _ }) => {
  await page.evaluate(() => {
    const Real = window.Worker;
    window.Worker = class extends Real {
      constructor(url: string | URL, options?: WorkerOptions) {
        if (String(url).includes('layout.worker')) throw new Error('refused');
        super(url, options);
      }
    };
  });
  await run(page, 'two');
  await expect(newest(page).locator('.graph-says')).toHaveText(
    'The drawing could not be arranged.',
  );
  await expect(newest(page).getByRole('img', { name: /^Graph of 2 nodes/ })).toBeVisible();
});

for (const [used, use] of [
  [
    'focused',
    (page: Page) => newest(page).getByRole('tabpanel').locator('[tabindex="0"]').first().focus(),
  ],
  [
    'scrolled',
    (page: Page) =>
      newest(page)
        .getByRole('tabpanel')
        .evaluate((panel) => {
          for (const box of panel.querySelectorAll('*')) box.scrollTop = 100;
          // A scroll is told at the next frame: it must be, before the answer ends.
          return new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done)));
        }),
  ],
  ['untouched', async () => {}],
] as const) {
  app(
    `a table ${used} while rows arrive keeps or gives its place`,
    async ({ page, app: served }) => {
      await run(page, 'held many');
      await expect(newest(page).locator('.count')).toHaveText('200 rows so far');
      await expect(tab(page, 'Graph')).toHaveCount(0);
      await use(page);
      served.release();
      await expect(newest(page).getByRole('heading', { level: 2 })).toHaveText('Complete');
      await expect(tab(page, 'Graph')).toHaveCount(1);
      const chosen = used === 'untouched' ? 'Graph' : 'Table';
      await expect(tab(page, chosen)).toHaveAttribute('aria-selected', 'true');
    },
  );
}
