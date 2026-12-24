/** The application's first load: its own files only, under the policy, and ready. */
import { expect, test } from '@playwright/test';
import { PRODUCT } from '../apps/browser/src/name.ts';
import { open, watch } from '../scripts/browser.ts';
import { loadProblems } from '../scripts/load.ts';
import { APP } from '../scripts/outputs.ts';
import { closing } from './closing.ts';
import { POLICY } from './served.ts';
import { staticServer } from './static-server.ts';

test('the application loads under the policy and names itself', async ({ page }) => {
  await closing(async ({ later }) => {
    const server = await staticServer(APP);
    later(() => server.close());
    const { load, settled } = await watch(page.context(), server.origin);
    const answer = await open(page, server.origin, load.errors);
    expect(answer?.headers()['content-security-policy']).toBe(POLICY);
    await expect(page).toHaveTitle(PRODUCT);
    await expect(page.getByRole('navigation', { name: 'Main' })).toContainText(PRODUCT);
    await expect(page.getByRole('heading', { name: 'No results yet' })).toBeVisible();
    // The theme's button, one beside the editor and the statements to start from: the dialog's are
    // not there until asked for.
    await expect(page.getByRole('button')).toHaveText([
      /^(Dark|Light)$/,
      'Run',
      /^MATCH/,
      /^MATCH/,
      /^MATCH/,
    ]);
    expect(loadProblems(server, await settled())).toEqual([]);
  });
});
