import type { BrowserContext, Page } from '@playwright/test';
import { type PageLoad, settling } from './load.ts';

/** How long a page gets to report ready, and its requests to end. */
const PATIENCE = 10_000;

/** Long enough for a policy report to follow what caused it. */
const QUIET = 500;

/** Runs in the page before its own code: a file that arrives but cannot be used is an error. */
function reportUnusable(): void {
  addEventListener(
    'error',
    ({ target }) => {
      if (target instanceof Element) console.error(`could not use: ${target.outerHTML}`);
    },
    true,
  );
  document.fonts.addEventListener('loadingerror', (event) => {
    const { fontfaces } = event as FontFaceSetLoadEvent;
    console.error(`could not use a font: ${fontfaces.map(({ family }) => family).join()}`);
  });
}

/** Records what a fresh context asks for and what goes wrong in it, and lets no other origin in. */
export async function watch(
  context: BrowserContext,
  origin: string,
  /** What is let through instead of all of the origin, judged by method and address. */
  allows?: (method: string, url: URL) => boolean,
) {
  const load: PageLoad = { requests: [], errors: [] };
  const requests = settling(QUIET, PATIENCE);
  context.on('requestfinished', (request) => requests.ended(request));
  context.on('request', (request) => {
    requests.started(request);
    load.requests.push({ method: request.method(), url: request.url() });
  });
  context.on('requestfailed', (request) => {
    requests.ended(request);
    load.errors.push(`request failed: ${request.url()} ${request.failure()?.errorText}`);
  });
  context.on('console', (message) => {
    if (message.type() === 'error') load.errors.push(message.text());
  });
  context.on('weberror', (error) => load.errors.push(error.error().message));
  await context.route(
    (url) => allows !== undefined || url.origin !== origin,
    (route) => {
      const request = route.request();
      return allows?.(request.method(), new URL(request.url())) ? route.continue() : route.abort();
    },
  );
  await context.routeWebSocket(/./, (socket) => {
    load.requests.push({ method: 'WEBSOCKET', url: socket.url() });
    // Listed, so the load fails whether or not the close succeeds.
    socket.close().catch((error: Error) => load.errors.push(error.message));
  });
  await context.addInitScript(reportUnusable);
  return {
    load,
    /** Waits for the requests to end; a report of them never ending joins the errors. */
    settled: async () => {
      load.errors.push(...(await requests.settled()));
      return load;
    },
  };
}

/** Opens the page and waits until it says its first work is done; a quiet network alone does not. */
export async function open(page: Page, origin: string, errors: string[]) {
  // Only to the answer: what follows is bounded here.
  const answer = await page.goto(`${origin}/`, { waitUntil: 'commit' });
  await page
    .locator('html[data-ready]')
    .waitFor({ state: 'attached', timeout: PATIENCE })
    .catch(() => errors.push('the page did not set data-ready on its root element'));
  return answer;
}

/** Loads the page once in a fresh headless shell and reports what it asked for. */
export async function pageLoad(origin: string): Promise<PageLoad> {
  // Loaded here: the gate starts before an install.
  const { chromium } = await import('@playwright/test');
  const browser = await chromium.launch({ headless: true });
  try {
    const context = await browser.newContext({ serviceWorkers: 'block' });
    const { load, settled } = await watch(context, origin);
    await open(await context.newPage(), origin, load.errors);
    return await settled();
  } finally {
    await browser.close();
  }
}
