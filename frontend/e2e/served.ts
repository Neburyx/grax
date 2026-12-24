/** The built test page and a database server of its own behind it, and the watch on both. */
import { readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test as base, expect, type Page } from '@playwright/test';
import { open, watch } from '../scripts/browser.ts';
import { entryScript } from '../scripts/checks.ts';
import { HARNESS, OUTPUT } from '../scripts/outputs.ts';
import { REPOSITORY } from '../scripts/repository.ts';
import { serverProgram, startServer } from './server.ts';
import { staticServer } from './static-server.ts';

/** What the database server sends with its page. */
export const POLICY =
  "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; font-src 'self'; worker-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'";

type Site = Awaited<ReturnType<typeof staticServer>> & {
  /** The database server itself, for a test to fill and to ask. */
  database: string;
};

/** A database server of the worker's own, for as long as `use` runs. */
async function withDatabase(use: (origin: string) => Promise<void>) {
  const database = await startServer({
    // Built here, from this checkout; nothing can name another program.
    command: [serverProgram(REPOSITORY, join(OUTPUT, 'cargo'))],
    // Not on the drive of the build, which other builds may keep busy.
    parent: tmpdir(),
  });
  try {
    await use(database.origin);
  } finally {
    await database.stop();
  }
}

// The first build of the server takes minutes.
const ONCE = { scope: 'worker', timeout: 1_800_000 } as const;

export const test = base.extend<object, { site: Site }>({
  site: [
    // biome-ignore lint/correctness/noEmptyPattern: Playwright reads the pattern for the needs.
    async ({}, use) => {
      await withDatabase(async (database) => {
        const site = await staticServer(HARNESS, database);
        try {
          await use(Object.assign(site, { database }));
        } finally {
          await site.close();
        }
      });
    },
    ONCE,
  ],
});

/** For tests that put a page of their own in front of the database server. */
export const withServer = base.extend<object, { database: string }>({
  // biome-ignore lint/correctness/noEmptyPattern: Playwright reads the pattern for the needs.
  database: [async ({}, use) => withDatabase(use), ONCE],
});

/**
 * Loads the built page. What follows states exactly every request, in the order of its cause, and
 * the browser's list and the server's must both be that.
 */
export async function loadPage(page: Page, site: Site, failing: RegExp[] = []) {
  site.log.length = 0;
  site.violations.length = 0;
  const watched = await watch(page.context(), site.origin);
  const answer = await open(page, site.origin, watched.load.errors);
  expect(answer?.headers()['content-security-policy']).toBe(POLICY);
  const entry = entryScript(readFileSync(join(HARNESS, 'index.html'), 'utf8'));
  const worker = [...site.files.keys()].find((path) => /^\/assets\/worker-/.test(path));
  /**
   * A path alone is a `GET`; another is `METHOD path`, with its status unless that is 200, and
   * `cut` after the status of an answer that must be broken off.
   */
  const asked = async (...more: string[]) => {
    const all = ['/', `/${entry}`, `${worker}`, ...more].map((each) => {
      const [method = '', path = '', status = '200', cut] = each.startsWith('/')
        ? ['GET', each]
        : each.split(' ');
      return { method, path, status: Number(status), cut: cut === 'cut' };
    });
    const logged = () =>
      site.log.map(({ method, path, status, cut = false }) => ({ method, path, status, cut }));
    // The server may learn that a connection ended after the browser has: its list is waited for.
    await expect.poll(logged).toEqual(all);
    const { requests, errors } = await watched.settled();
    // Nothing is awaited from here on, so that all that has been recorded is asserted.
    expect(requests).toEqual(
      all.map(({ method, path }) => ({ method, url: `${site.origin}${path}` })),
    );
    expect(logged()).toEqual(all);
    // Only what the test says must fail, and all of it.
    expect(errors).toEqual(failing.map((error) => expect.stringMatching(error)));
    expect(site.violations).toEqual([]);
  };
  return asked;
}
