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
    // The rail's, the editor's Run and the statements to start from; no dialog until asked for.
    const rail = page.getByRole('navigation').getByRole('button');
    await expect(rail).toHaveText(['Schema', 'History', 'Saved', /^(Dark|Light)$/]);
    const editor = page.getByRole('region', { name: 'Editor' });
    await expect(editor.getByRole('button', { name: 'Run', exact: true })).toHaveCount(1);
    await expect(page.getByRole('region', { name: 'Results' }).getByRole('button')).toHaveText([
      /^MATCH/,
      /^MATCH/,
      /^MATCH/,
    ]);
    await expect(page.getByRole('dialog')).toHaveCount(0);
    expect(loadProblems(server, await settled())).toEqual([]);
  });
});
