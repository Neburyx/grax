/**
 * The life of a drawing: how many are kept, what is let go and what comes back, and what stops the
 * work on one. A stand-in for the database server gives the results. WebGL contexts and layout
 * workers are counted in the page.
 */
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { expect, type Locator, type Page, test } from '@playwright/test';
import { open, watch } from '../scripts/browser.ts';
import { APP } from '../scripts/outputs.ts';
import { editor, paste } from './editor-page.ts';
import { staticServer } from './static-server.ts';

const DB = '00000000000000000000000000001234';
const node = (id: string, labels = ['Person']) => ({
  $grax: 'node',
  v: { db: DB, id, labels, props: {} },
});
const edge = (id: string, src: string, dst: string) => ({
  $grax: 'edge',
  v: { db: DB, id, type: 'KNOWS', src, dst, props: {} },
});

/** The rows of each statement a case may run; one column. */
const RESULTS: Record<string, unknown[]> = {
  scalar: [1],
  two: [[node('1'), node('2', ['City'])], edge('5', '1', '2')],
  big: Array.from({ length: 600 }, (_, at) => node(`${at + 1}`)),
};

/** A statement that begins `held ` is left open: its run goes on until it is stopped. */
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

/**
 * Counts, from now on, the contexts of canvases that are in the page, so not the probe's, and the
 * layout workers. A layout worker is stood in for by one that never answers: its drawing is being
 * arranged until it is stopped.
 */
function count(page: Page, { stall = false } = {}) {
  return page.evaluate((stall) => {
    const contexts = new Set<WebGL2RenderingContext>();
    const counts = { most: 0, probes: 0, started: 0, ended: 0, live: () => 0 };
    counts.live = () => [...contexts].filter((context) => !context.isContextLost()).length;
    Object.assign(window, { counts });
    const original = HTMLCanvasElement.prototype.getContext;
    HTMLCanvasElement.prototype.getContext = function (this: HTMLCanvasElement, ...args) {
      const context = original.apply(this, args);
      if (args[0] === 'webgl2' && context && this.isConnected) {
        contexts.add(context as WebGL2RenderingContext);
        counts.most = Math.max(counts.most, counts.live());
      } else if (args[0] === 'webgl2') counts.probes++;
      return context;
    } as typeof original;
    window.Worker = new Proxy(window.Worker, {
      construct(Real, [url, options]) {
        if (!String(url).includes('layout.worker')) return new Real(url, options);
        counts.started++;
        // Stood in for, it is no worker at all: no file is left half loaded when it is ended.
        const worker = stall
          ? ({ postMessage: () => {}, terminate: () => {} } as unknown as Worker)
          : new Real(url, options);
        const terminate = worker.terminate.bind(worker);
        // Once: a second call ends nothing.
        let ended = false;
        worker.terminate = () => {
          if (!ended) counts.ended++;
          ended = true;
          terminate();
        };
        return worker;
      },
    });
  }, stall);
}

interface Counts {
  most: number;
  probes: number;
  live: number;
  workers: number;
  started: number;
}
const counts = (page: Page): Promise<Counts> =>
  page.evaluate(() => {
    const { counts } = window as never as {
      counts: {
        most: number;
        probes: number;
        started: number;
        ended: number;
        live: () => number;
      };
    };
    const { most, probes, started, ended } = counts;
    return { most, probes, live: counts.live(), workers: started - ended, started };
  });

/** The application, loaded; every case ends with no violation and no error. */
const app = test.extend<{ app: () => void }>({
  app: async ({ page }, use, { annotations }) => {
    const database = await standIn();
    const server = await staticServer(APP, database.origin);
    try {
      const { load, settled } = await watch(page.context(), server.origin);
      await open(page, server.origin, load.errors);
      await use(database.release);
      await settled();
      // A run that is stopped breaks off its request, where the server does not end it.
      const stops = annotations.some(({ type }) => type === 'stops a run');
      const errors = load.errors.filter(
        (error) => !(stops && /\/query net::ERR_ABORTED$/.test(error)),
      );
      expect([server.violations, errors]).toEqual([[], []]);
    } finally {
      database.close();
      await server.close();
    }
  },
});

const card = (page: Page, id: number) =>
  page.getByRole('article', { name: new RegExp(`^Result ${id},`) });
const picture = (card: Locator) => card.getByRole('img', { name: /^Graph of/ });

async function run(page: Page, statement: string) {
  await editor(page).click();
  await page.keyboard.press('ControlOrMeta+a');
  await paste(page, statement);
  await page.getByRole('button', { name: 'Run', exact: true }).click();
}
/** The drawing is there, and no layout is left running for it. */
async function drawn(page: Page, id: number) {
  await expect(picture(card(page, id))).toBeVisible();
  await expect(card(page, id).locator('.graph-says')).toHaveCount(0);
}
/** After a scroll, waits until the drawings that were to be let go and made have been. */
async function threeKept(page: Page) {
  // What is in view is told at a frame: two, so that it has been.
  await page.evaluate(
    () => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done))),
  );
  await expect(page.getByRole('img', { name: /^Graph of/ })).toHaveCount(3);
  await expect.poll(async () => (await counts(page)).live).toBe(3);
}
const sighted = (page: Page, id: number) =>
  card(page, id)
    .locator('.graph')
    .evaluate((element) => element.scrollIntoView({ block: 'center' }));

app('of fifteen drawings no more than three are kept', async ({ page, app: _ }) => {
  // Tall enough for more than three of them at once.
  await page.setViewportSize({ width: 1000, height: 3000 });
  await count(page, { stall: true });
  // Ten are kept beside the pinned ones, of which there may be five.
  for (let id = 1; id <= 15; id++) {
    await run(page, 'two');
    // A new result is drawn, whatever else is. The next run would stop one still being prepared.
    await expect(picture(card(page, id))).toBeVisible();
    if (id <= 5)
      await card(page, id)
        .getByRole('button', { name: `Pin result ${id}` })
        .click();
  }
  await expect(page.getByRole('tab', { name: 'Graph' })).toHaveCount(15);
  await page.locator('.feed').evaluate((feed) => {
    feed.scrollTop = 0;
  });
  const pictures = page.getByRole('img', { name: /^Graph of/ });
  const waiting = page.getByRole('button', { name: /^Draw: result/ });
  await threeKept(page);
  await expect(waiting.first()).toBeVisible();
  await expect(
    page.getByText('Not drawn: only 3 drawings are kept at once.').first(),
  ).toBeVisible();

  // Asked for: it is drawn, and another says it is not. One button is held to, by its name.
  const name = (await waiting.first().getAttribute('aria-label')) ?? '';
  const id = Number(name.split(' ').at(-1));
  const before = await waiting.count();
  await page.getByRole('button', { name, exact: true }).click();
  await expect(picture(card(page, id))).toBeVisible();
  await expect(card(page, id).locator('.graph')).toBeFocused();
  await expect(pictures).toHaveCount(3);
  await expect(waiting).toHaveCount(before);

  // To the far end, to the middle and back to the top: each that comes into view is drawn.
  for (const at of [6, 11, 5]) {
    await sighted(page, at);
    await threeKept(page);
    await expect(
      picture(card(page, at)).or(card(page, at).getByRole('button', { name: /^Draw:/ })),
    ).toBeVisible();
  }
  expect(await counts(page)).toMatchObject({ most: 3, probes: 1 });
});

app(
  'a view put in sight takes a seat; a button that goes leaves the focus',
  async ({ page, app: _ }) => {
    await page.setViewportSize({ width: 1000, height: 3000 });
    await count(page, { stall: true });
    for (let id = 1; id <= 4; id++) {
      await run(page, 'two');
      await expect(picture(card(page, id))).toBeVisible();
    }
    const draw = (id: number) => card(page, id).getByRole('button', { name: `Draw: result ${id}` });
    await expect(draw(1)).toBeVisible();
    // By its Graph tab, then by being unfolded.
    await card(page, 1).getByRole('tab', { name: 'Table' }).click();
    await card(page, 1).getByRole('tab', { name: 'Graph' }).click();
    await expect(picture(card(page, 1))).toBeVisible();
    await expect(draw(2)).toBeVisible();
    await card(page, 2).getByRole('button', { name: 'Fold result 2' }).click();
    await card(page, 2).getByRole('button', { name: 'Unfold result 2' }).click();
    await expect(picture(card(page, 2))).toBeVisible();
    await expect(draw(3)).toBeVisible();

    // A seat comes free while the button has the focus.
    await draw(3).focus();
    await card(page, 4)
      .locator('canvas')
      .evaluateAll((all) => {
        for (const canvas of all as HTMLCanvasElement[]) {
          canvas.getContext('webgl2')?.getExtension('WEBGL_lose_context')?.loseContext();
        }
      });
    await expect(picture(card(page, 3))).toBeVisible();
    await expect(card(page, 3).locator('.graph')).toBeFocused();
  },
);

app('a drawing let go is drawn again as it was left', async ({ page, app: _ }) => {
  await page.emulateMedia({ colorScheme: 'light' });
  await page.setViewportSize({ width: 900, height: 600 });
  await count(page);
  await run(page, 'two');
  await drawn(page, 1);
  await sighted(page, 1);
  const stage = card(page, 1).locator('.graph-stage');
  const box = await stage.boundingBox();
  if (!box) throw new Error('no drawing');
  // Its middle only: what lies over its edges may be painted a shade off from one time to the next.
  const image = async () => {
    const at = await stage.boundingBox();
    if (!at) throw new Error('no drawing');
    const clip = { x: at.x + 20, y: at.y + 60, width: at.width - 80, height: at.height - 120 };
    return page.screenshot({ clip });
  };
  const seed = await image();
  // Zoomed about a place off the middle, so that both the zoom and the pan are the reader's.
  await page.mouse.move(box.x + box.width / 4, box.y + box.height / 4);
  await page.keyboard.down('Control');
  await page.mouse.wheel(0, 80);
  await page.keyboard.up('Control');
  await page.mouse.move(0, 0);
  await expect.poll(async () => (await image()).equals(seed)).toBe(false);
  const left = await image();

  for (let id = 2; id <= 5; id++) await run(page, 'scalar');
  await expect.poll(async () => (await counts(page)).live).toBe(0);
  await expect(picture(card(page, 1))).toHaveCount(0);

  await sighted(page, 1);
  await drawn(page, 1);
  await page.mouse.move(0, 0);
  await expect.poll(async () => (await image()).equals(left)).toBe(true);
  // Arranged once: where it got to was kept.
  expect(await counts(page)).toMatchObject({ live: 1, started: 1, workers: 0 });

  // The theme as it is when drawn again, not as it was when let go.
  await page.emulateMedia({ colorScheme: 'dark' });
  await expect.poll(async () => (await image()).equals(left)).toBe(false);
  const dark = await image();
  await page.emulateMedia({ colorScheme: 'light' });
  await expect.poll(async () => (await image()).equals(left)).toBe(true);
  await page.locator('.feed').evaluate((feed) => {
    feed.scrollTop = 0;
  });
  await expect.poll(async () => (await counts(page)).live).toBe(0);
  await page.emulateMedia({ colorScheme: 'dark' });
  await sighted(page, 1);
  await drawn(page, 1);
  await expect.poll(async () => (await image()).equals(dark)).toBe(true);
});

app('a lost context is said, and drawn again only when asked', async ({ page, app: _ }) => {
  await page.setViewportSize({ width: 900, height: 600 });
  await count(page);
  await run(page, 'two');
  await drawn(page, 1);
  await card(page, 1)
    .locator('canvas')
    .evaluateAll((all) => {
      for (const canvas of all as HTMLCanvasElement[]) {
        canvas.getContext('webgl2')?.getExtension('WEBGL_lose_context')?.loseContext();
      }
    });
  const said = card(page, 1).locator('.graph-rest p');
  await expect(said).toContainText('The drawing was lost:');
  await expect(card(page, 1).locator('canvas')).toHaveCount(0);

  // Scrolling away and back draws nothing.
  for (let id = 2; id <= 5; id++) await run(page, 'scalar');
  await sighted(page, 1);
  await expect(said).toBeInViewport();
  await expect(card(page, 1).locator('canvas')).toHaveCount(0);

  await card(page, 1).getByRole('button', { name: 'Draw again: result 1' }).click();
  await drawn(page, 1);
  expect((await counts(page)).live).toBe(1);
});

app('a drawing that goes takes its context and its worker', async ({ page, app: _ }) => {
  await count(page, { stall: true });
  await run(page, 'two');
  const first = card(page, 1);
  const arranging = async (started: number) => {
    await expect(first.locator('.graph-says')).toHaveText('Arranging the graph');
    expect(await counts(page)).toMatchObject({ live: 1, workers: 1, started });
  };
  const gone = () => expect.poll(() => counts(page)).toMatchObject({ live: 0, workers: 0 });

  await arranging(1);
  await first.getByRole('tab', { name: 'Table' }).click();
  await gone();
  await first.getByRole('tab', { name: 'Graph' }).click();
  await arranging(2);
  await first.getByRole('button', { name: 'Fold result 1' }).click();
  await gone();
  await first.getByRole('button', { name: 'Unfold result 1' }).click();
  await arranging(3);
  await first.getByRole('button', { name: 'Close result 1' }).click();
  await gone();
});

app('a new run stops the layout, and the drawing stays', async ({ page, app: _ }) => {
  await page.setViewportSize({ width: 900, height: 1200 });
  await count(page, { stall: true });
  await run(page, 'two');
  await expect(card(page, 1).locator('.graph-says')).toHaveText('Arranging the graph');
  await run(page, 'scalar');
  await expect(card(page, 1).locator('.graph-says')).toHaveCount(0);
  await expect(picture(card(page, 1))).toBeVisible();
  expect(await counts(page)).toMatchObject({ live: 1, workers: 0, started: 1 });
});

/**
 * Holds every timer that waits for no time, to be let go a turn at a time, and moves the clock on at
 * each reading, so that a model that is built in slices pauses at every chance.
 */
function hold(page: Page) {
  return page.evaluate(() => {
    const later = window.setTimeout.bind(window);
    const clock = performance.now.bind(performance);
    const held: (() => void)[] = [];
    let ahead = 0;
    performance.now = () => {
      ahead += 60;
      return clock() + ahead;
    };
    window.setTimeout = ((task: () => void, delay?: number) => {
      if (delay) return later(task, delay);
      return held.push(task);
    }) as typeof window.setTimeout;
    Object.assign(window, {
      held,
      turn: () => {
        for (const task of held.splice(0)) task();
      },
      free: () => {
        window.setTimeout = later as typeof window.setTimeout;
        performance.now = clock;
        for (const task of held.splice(0)) task();
      },
    });
  });
}
const held = (page: Page) =>
  page.evaluate(() => (window as never as { held: unknown[] }).held.length);
const turn = (page: Page) => page.evaluate(() => (window as never as { turn: () => void }).turn());

app(
  'between the slices of a large model a click is heard, and a new run stops it',
  { annotation: { type: 'stops a run' } },
  async ({ page, app: end }) => {
    await page.setViewportSize({ width: 1000, height: 1400 });
    await count(page);
    await run(page, 'held scalar');
    await expect(page.getByRole('button', { name: 'Stop result 1' })).toBeVisible();
    await hold(page);
    await run(page, 'big');
    const large = card(page, 2);
    await expect(large.locator('.graph-says')).toHaveText('Preparing the drawing.');
    // The turn after the sentence is shown, which begins the model.
    await expect.poll(() => held(page)).toBeGreaterThan(0);
    await turn(page);
    await expect.poll(() => held(page)).toBeGreaterThan(0);
    await expect(large.locator('canvas')).toHaveCount(0);

    // Part built: Stop of the other run is heard.
    await page.getByRole('button', { name: 'Stop result 1' }).click();
    await expect(card(page, 1)).not.toHaveAccessibleName(/Running/);
    await expect(large.locator('canvas')).toHaveCount(0);

    await run(page, 'held scalar');
    await expect(large.locator('.graph-rest p')).toHaveText(
      'Not drawn: a new run stopped the drawing.',
    );
    await page.evaluate(() => (window as never as { free: () => void }).free());
    await expect(large.locator('canvas')).toHaveCount(0);

    // The run that stopped it ends: it is drawn, unasked.
    end();
    await drawn(page, 2);
    await expect(picture(large)).toHaveAccessibleName(/^Graph of 600 nodes/);
  },
);
