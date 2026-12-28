/**
 * The drawing engine under the content policy, on the test page and with no database server: what
 * it draws is read from the pixels of a screenshot.
 */
import { type Browser, expect, type Page, test } from '@playwright/test';
import { watch } from '../scripts/browser.ts';
import { HARNESS } from '../scripts/outputs.ts';
import { staticServer } from './static-server.ts';

test.use({ hasTouch: true });

type Point = { x: number; y: number };
type Colour = [number, number, number];
type Shot = { width: number; data: number[] };

const BLUE: Colour = [0x1f, 0x5f, 0xd0];
const RED: Colour = [0xd0, 0x34, 0x2c];
const GREEN: Colour = [0x0a, 0x8f, 0x3c];
const GREY: Colour = [0x70, 0x70, 0x70];
const WHITE: Colour = [0xff, 0xff, 0xff];

/** Decodes on a page of its own, which has no policy. */
async function screenshot(browser: Browser, page: Page): Promise<Shot> {
  const image = await page.locator('#graph').screenshot({ scale: 'css' });
  const decoder = await browser.newPage();
  try {
    return await decoder.evaluate(async (encoded) => {
      const bytes = Uint8Array.from(atob(encoded), (one) => one.charCodeAt(0));
      const bitmap = await createImageBitmap(new Blob([bytes]));
      const canvas = new OffscreenCanvas(bitmap.width, bitmap.height);
      const context = canvas.getContext('2d') as OffscreenCanvasRenderingContext2D;
      context.drawImage(bitmap, 0, 0);
      const { data } = context.getImageData(0, 0, bitmap.width, bitmap.height);
      return { width: bitmap.width, data: Array.from(data) };
    }, image.toString('base64'));
  } finally {
    await decoder.close();
  }
}

/** Whether the pixel is nearer to this colour than blur between it and white would be. */
function is({ width, data }: Shot, x: number, y: number, colour: Colour): boolean {
  const at = (Math.round(y) * width + Math.round(x)) * 4;
  return colour.every((part, index) => Math.abs((data[at + index] ?? -999) - part) <= 60);
}

/** How many separate runs of the colour the pixels hold, in order. */
function runs(shot: Shot, points: Point[], colour: Colour): number {
  const found = points.map(({ x, y }) => is(shot, x, y, colour));
  return found.filter((one, at) => one && !found[at - 1]).length;
}

const span = (from: number, to: number) =>
  Array.from({ length: Math.round(to - from) + 1 }, (_, at) => from + at);

test('the engine draws and arranges under the policy, and lets the page scroll', async ({
  browser,
  page,
}) => {
  const site = await staticServer(HARNESS);
  try {
    const { load, settled } = await watch(page.context(), site.origin);
    // Which canvases got which context.
    await page.addInitScript(() => {
      const made = new Map<HTMLCanvasElement, string>();
      const original = HTMLCanvasElement.prototype.getContext;
      HTMLCanvasElement.prototype.getContext = function (this: HTMLCanvasElement, ...args) {
        const context = original.apply(this, args);
        if (context && String(args[0]).startsWith('webgl')) made.set(this, String(args[0]));
        return context;
      } as typeof original;
      Object.assign(window, {
        webgl: () => [...made].map(([canvas, kind]) => `${kind} ${canvas.isConnected}`),
      });
    });
    const workers: string[] = [];
    page.on('worker', (worker) => workers.push(worker.url()));
    await page.goto(`${site.origin}/graph.html`);
    await expect(page.locator('html[data-ready]')).toBeAttached();
    await expect(page.locator('#status')).toHaveText('arranged in 5 steps, 3 moved');
    // One worker, from the file of the build: none from a `blob:` address.
    const file = [...site.files.keys()].find((path) => /graph\.worker-.*\.js$/.test(path));
    expect(workers).toEqual([`${site.origin}${file}`]);

    // The probe's context, given back, and one for the drawing.
    const contexts = await page.evaluate(() =>
      (window as unknown as { webgl(): string[] }).webgl(),
    );
    expect(contexts.sort()).toEqual(['webgl2 false', 'webgl2 true']);

    const places = JSON.parse(
      (await page.locator('#graph').getAttribute('data-places')) ?? '',
    ) as Record<'a' | 'b' | 'c', Point>;
    const { a, b, c } = places;
    const shot = await screenshot(browser, page);
    expect(is(shot, a.x, a.y, BLUE), 'node a').toBe(true);
    expect(is(shot, b.x, b.y, BLUE), 'node b').toBe(true);

    // The parallel pair: two runs of its colour across the middle, and none on the straight line.
    const middle = (a.x + b.x) / 2;
    const across = span(a.y - 80, a.y + 80).map((y) => ({ x: middle, y }));
    expect(runs(shot, across, RED), 'parallel edges').toBe(2);
    expect(is(shot, middle, a.y, WHITE), 'bowed, not straight').toBe(true);

    // The loop: its colour around node a, outside the node.
    const around = span(a.x - 70, a.x + 70)
      .flatMap((x) => span(a.y - 70, a.y + 40).map((y) => ({ x, y })))
      .filter(({ x, y }) => x >= 0 && Math.hypot(x - a.x, y - a.y) > 20);
    expect(around.filter(({ x, y }) => is(shot, x, y, GREEN)).length, 'loop').toBeGreaterThan(40);

    // The ring: from the centre leftwards, canvas, then ring, then canvas. No edge comes that way.
    const leftwards = span(0, 30).map((step) => ({ x: c.x - step, y: c.y }));
    expect(is(shot, c.x, c.y, WHITE), 'hollow').toBe(true);
    expect(runs(shot, leftwards, GREY), 'ring').toBe(1);
    expect(is(shot, c.x - 30, c.y, WHITE), 'the ring ends').toBe(true);

    // A plain wheel and a touch drag over the drawing scroll the page.
    const scrolled = () => page.evaluate(() => window.scrollY);
    const box = await page.locator('#graph').boundingBox();
    if (!box) throw new Error('no drawing');
    const centre = { x: box.x + box.width / 2, y: box.y + box.height / 2 };
    await page.mouse.move(centre.x, centre.y);
    await page.mouse.wheel(0, 100);
    // All of the wheel's way, so that none of it is taken for the touch's.
    await expect.poll(scrolled).toBe(100);
    const session = await page.context().newCDPSession(page);
    // Step by step: `Input.synthesizeScrollGesture` with touch scrolls no page in Chromium on Linux.
    const touch = (type: 'touchStart' | 'touchMove' | 'touchEnd', ...touchPoints: Point[]) =>
      session.send('Input.dispatchTouchEvent', { type, touchPoints });
    await touch('touchStart', centre);
    for (let step = 1; step <= 10; step++) {
      await touch('touchMove', { x: centre.x, y: centre.y - step * 10 });
    }
    await touch('touchEnd');
    await expect.poll(scrolled).toBeGreaterThan(150);

    await expect(page.locator('style')).toHaveCount(0);
    await settled();
    expect(load.errors).toEqual([]);
    expect(site.violations).toEqual([]);
  } finally {
    await site.close();
  }
});
