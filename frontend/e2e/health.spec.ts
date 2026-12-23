import { decodeHealth } from '@grax/wire';
import { expect } from '@playwright/test';
import { loadPage, test } from './served.ts';

test('the server answers for its health through the forwarder', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  // From the page itself: only its own fetch says that it is of the same origin.
  const answer = await page.evaluate(async () => {
    const response = await fetch('/health');
    return { status: response.status, text: await response.text() };
  });
  expect(answer.status).toBe(200);
  expect(decodeHealth(answer.text)).toMatchObject({
    state: 'running',
    activeReads: 0n,
    activeWrites: 0n,
  });
  await asked('/health');
});
