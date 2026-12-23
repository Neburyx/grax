/** A large answer read by the built page, measured: a small one always, the full one by its tag. */
import type { RequestListener } from 'node:http';
import { cpus, loadavg, release, totalmem, type } from 'node:os';
import { join } from 'node:path';
import { expect, type Page, test } from '@playwright/test';
import { FULL_SIZE_ALLOWED } from '../scripts/checks.ts';
import { REPOSITORY } from '../scripts/repository.ts';
import {
  bigStream,
  covered,
  isBenchmark,
  mostWaiting,
  openReport,
  overLimits,
  PLANTED_MS,
  refuseBenchmark,
  SMALL_BYTES,
} from './big-stream.ts';
import { closing } from './closing.ts';
import { loadPage } from './served.ts';
import { staticServer } from './static-server.ts';

const OUTPUT = join(REPOSITORY, 'target/frontend');

/** Stands for the database server: every statement gets the stream, and its making is timed. */
const serving =
  (answer: (handle: string) => Buffer, made: (ms: number) => void): RequestListener =>
  (incoming, outgoing) => {
    const parts: Buffer[] = [];
    incoming.on('data', (part: Buffer) => parts.push(part));
    incoming.on('end', () => {
      const { query_handle } = JSON.parse(Buffer.concat(parts).toString());
      outgoing.writeHead(200, { 'Content-Type': 'application/x-ndjson' });
      const from = performance.now();
      const body = answer(query_handle);
      made(performance.now() - from);
      outgoing.end(body);
    });
  };

/** Stamps each message of the worker when it is posted, and when the page begins to handle it. */
async function watchMessages(page: Page) {
  await page.addInitScript(() => {
    const held = window as unknown as { messages: [number, number][] };
    held.messages = [];
    window.Worker = class extends Worker {
      constructor(...args: ConstructorParameters<typeof Worker>) {
        super(...args);
        // Added before the client's own handler, so it runs first.
        this.addEventListener('message', ({ data }) => {
          held.messages.push([data?.posted, performance.timeOrigin + performance.now()]);
        });
      }
    };
  });
  return async () => {
    await expect.poll(() => page.workers().length).toBe(1);
    await page.workers()[0]?.evaluate(() => {
      const post = self.postMessage.bind(self) as (message: unknown) => void;
      self.postMessage = (message: object) =>
        post({ ...message, posted: performance.timeOrigin + performance.now() });
    });
  };
}

/** In the page: runs the statement that is filled in, and watches the main thread meanwhile. */
async function measure(planted: number) {
  const turn = (ms: number) => new Promise((later) => setTimeout(later, ms));
  const busy = (ms: number) => {
    const until = performance.now() + ms;
    while (performance.now() < until);
  };
  /** A fixed piece of work: its time tells a slow or loaded machine. */
  const work = () => {
    const from = performance.now();
    let sum = 0;
    for (let at = 0; at < 5e7; at++) sum = (sum + at) % 1_000_003;
    return sum < 0 ? 0 : performance.now() - from;
  };
  const heap = () =>
    (performance as unknown as { memory?: { usedJSHeapSize: number } }).memory?.usedJSHeapSize ??
    null;
  const tasks: PerformanceEntry[] = [];
  const observer = new PerformanceObserver((list) => tasks.push(...list.getEntries()));
  observer.observe({ type: 'longtask' });
  const recorded = async () => {
    await turn(200);
    tasks.push(...observer.takeRecords());
    return tasks.splice(0);
  };
  await turn(0);
  const from = performance.now();
  busy(planted);
  const to = performance.now();
  const plantedTasks = (await recorded()).map(({ startTime, duration }): [number, number] => [
    startTime,
    duration,
  ]);
  const workBeforeMs = work();
  await recorded();

  const outcome = document.getElementById('outcome') as HTMLElement;
  let peak = heap();
  const sample = setInterval(() => {
    peak = peak === null ? null : Math.max(peak, heap() ?? 0);
  }, 50);
  try {
    const start = performance.now();
    const end = await new Promise<number>((settled, failed) => {
      new MutationObserver((_, self) => {
        const { textContent } = outcome;
        const kind = outcome.dataset.kind;
        if (!kind && (textContent === 'running' || !textContent)) return;
        self.disconnect();
        // An end without a kind is one that the client did not tell: a run not sent.
        if (kind) settled(performance.now());
        else failed(new Error(`the run ended as: ${textContent}`));
      }).observe(outcome, { attributes: true, childList: true });
      (document.getElementById('run') as HTMLButtonElement).click();
    });
    const after = heap();
    const during = (await recorded()).filter(
      (task) => task.startTime + task.duration > start && task.startTime < end,
    );
    return {
      figures: {
        settleMs: end - start,
        // None recorded means none over the browser's own threshold of 50 ms.
        longestTaskMs: Math.max(0, ...during.map((task) => task.duration)),
        workBeforeMs,
        workAfterMs: work(),
        heapPeakBytes: peak === null ? null : Math.max(peak, after ?? 0),
        heapAfterBytes: after,
      },
      planted: [from, to] as [number, number],
      plantedTasks,
    };
  } finally {
    clearInterval(sample);
    observer.disconnect();
  }
}

const CASES = [
  { size: 'small', rows: 399, bytes: SMALL_BYTES, tag: [] as string[] },
  { size: 'full', rows: 9_999, bytes: 50 * 1024 * 1024, tag: ['@full-size'] },
];

for (const { size, rows, bytes, tag } of CASES) {
  /** The case's own report, from before its browser is started until after the case has ended. */
  const measured = test.extend<{ report: ReturnType<typeof openReport> }>({
    report: [
      // biome-ignore lint/correctness/noEmptyPattern: Playwright reads the pattern for the needs.
      async ({}, use) => {
        // By the size itself, before anything is made.
        refuseBenchmark(bytes, process.env[FULL_SIZE_ALLOWED]);
        const report = openReport(join(OUTPUT, `test-results/stream-${size}.json`));
        await use(report);
        report.close();
      },
      { auto: true },
    ],
  });
  measured(
    `the ${size} stream is read right and measured`,
    { tag },
    async ({ page, browser, report }) => {
      measured.setTimeout(120_000);
      const stream = bigStream(rows, bytes);
      expect(stream.answer('A'.repeat(22))).toHaveLength(bytes);
      await closing(async ({ listen, later }) => {
        let sourceMs: number | null = null;
        const upstream = await listen(
          serving(stream.answer, (ms) => {
            sourceMs = ms;
          }),
        );
        const served = await staticServer(join(OUTPUT, 'dist'), upstream);
        later(() => served.close());
        const stamp = await watchMessages(page);
        const asked = await loadPage(page, { ...served, database: upstream });
        await stamp();
        await page.getByRole('textbox', { name: 'Statement' }).fill('RETURN 1');
        await page.getByRole('checkbox', { name: 'Count rows only' }).check();

        const loadBefore = loadavg();
        const { figures, planted, plantedTasks } = await page.evaluate(measure, PLANTED_MS);
        const messages = await page.evaluate(
          () => (window as unknown as { messages: [number, number][] }).messages,
        );
        // Written before anything is asserted, so that a failed run leaves its figures.
        report.add({
          rows,
          bytes,
          ...figures,
          // The source's own time, within the settled time.
          sourceMs,
          planted,
          plantedTasks,
          messages: messages.length,
          mostWaiting: mostWaiting(messages),
          machine: {
            model: cpus()[0]?.model,
            cores: cpus().length,
            memoryBytes: totalmem(),
            os: `${type()} ${release()}`,
            browser: `chromium ${browser.version()}`,
          },
          loadBefore,
          loadAfter: loadavg(),
        });

        // Right before fast: the end, then every count and the two rows.
        const outcome = page.locator('#outcome');
        await expect(outcome).toHaveText('complete');
        await expect(outcome).toHaveAttribute('data-kind', 'stream');
        expect(JSON.parse((await outcome.getAttribute('data-tally')) ?? '')).toEqual(
          stream.expected,
        );
        await expect(page.locator('#result')).toHaveCount(1);
        await expect(page.locator('#result tr')).toHaveCount(0);
        // The record of long tasks works: without it the limit on them would say nothing.
        expect(planted[1] - planted[0]).toBeGreaterThanOrEqual(PLANTED_MS);
        expect(covered(plantedTasks, planted)).toBe(true);
        // Every message was stamped, and a header, rows and an end came among them.
        expect(messages.length).toBeGreaterThanOrEqual(4);
        expect(messages.filter(([posted]) => !(posted > 0))).toEqual([]);
        if (isBenchmark(bytes)) expect(overLimits(figures)).toEqual([]);
        await asked('POST /query');
        report.asserted();
      });
    },
  );
}

test('a run that is not sent ends the measurement as a failure', async ({ page }) => {
  await closing(async ({ later }) => {
    const served = await staticServer(join(OUTPUT, 'dist'));
    later(() => served.close());
    await page.goto(served.origin);
    await page.locator('html[data-ready]').waitFor({ state: 'attached' });
    // Half of a surrogate pair makes no request.
    await page.evaluate(() => {
      (document.getElementById('statement') as HTMLTextAreaElement).value =
        String.fromCharCode(0xd800);
    });
    await expect(page.evaluate(measure, 0)).rejects.toThrow('the run ended as: not sent');
  });
});
