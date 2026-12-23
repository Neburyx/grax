/** The built page and a database server of its own behind it, and the watch on both. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { test as base, expect, type Page } from '@playwright/test';
import { open, watch } from '../scripts/browser.ts';
import { entryScript } from '../scripts/checks.ts';
import { REPOSITORY } from '../scripts/repository.ts';
import { buildServer, startServer } from './server.ts';
import { staticServer } from './static-server.ts';

const OUTPUT = join(REPOSITORY, 'target/frontend');
/** What the database server sends with its page. */
const POLICY =
  "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; font-src 'self'; worker-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'";

type Site = Awaited<ReturnType<typeof staticServer>>;

export const test = base.extend<object, { site: Site }>({
  site: [
    // biome-ignore lint/correctness/noEmptyPattern: Playwright reads the pattern for the needs.
    async ({}, use) => {
      const database = await startServer({
        // Built here, from this checkout; nothing can name another program.
        command: [buildServer(REPOSITORY, join(OUTPUT, 'cargo'))],
        parent: join(OUTPUT, 'test-db'),
      });
      try {
        const site = await staticServer(join(OUTPUT, 'dist'), database.origin);
        try {
          await use(site);
        } finally {
          await site.close();
        }
      } finally {
        await database.stop();
      }
    },
    // The first build of the server takes minutes.
    { scope: 'worker', timeout: 1_800_000 },
  ],
});

/**
 * Loads the built page. What follows states exactly every request, in the order of its cause, and
 * the browser's list and the server's must both be that.
 */
export async function loadPage(page: Page, site: Site) {
  site.log.length = 0;
  site.violations.length = 0;
  const watched = await watch(page.context(), site.origin);
  const answer = await open(page, site.origin, watched.load.errors);
  expect(answer?.headers()['content-security-policy']).toBe(POLICY);
  const entry = entryScript(readFileSync(join(OUTPUT, 'dist/index.html'), 'utf8'));
  const asked = async (...paths: string[]) => {
    const { requests, errors } = await watched.settled();
    const all = ['/', `/${entry}`, ...paths];
    expect(errors).toEqual([]);
    expect(site.violations).toEqual([]);
    expect(requests).toEqual(all.map((path) => ({ method: 'GET', url: `${site.origin}${path}` })));
    expect(site.log).toEqual(all.map((path) => ({ method: 'GET', path, status: 200 })));
  };
  return asked;
}
