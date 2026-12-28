/** The Overview in the application. */
import { expect } from '@playwright/test';
import { fact, rail, refresh, test } from './admin-page.ts';

test('shows what the server says of itself', async ({ page, app: _ }) => {
  await rail(page, 'Admin').click();
  await expect(page.getByRole('heading', { name: 'Ready', exact: true })).toBeVisible();
  await expect(fact(page, 'Storage engine')).toHaveText('rocksdb');
  await expect(fact(page, 'Version')).toHaveText(/^\d+\.\d+/);
  await expect(fact(page, 'Reads open')).toHaveText(/^\d+$/);
  // The server reads some figures only once it has been asked for them.
  await expect(async () => {
    await refresh(page).click();
    await expect(fact(page, 'On disk')).toHaveText(/^\d[\d.]* (B|KiB|MiB)/, { timeout: 1_000 });
  }).toPass();
});

const MARKUP = '<img src=x onerror=alert(1)>\u202e';
/** As long as the reader of the metrics takes. */
const LONG = 'y'.repeat(1_000);

test('shows long and hostile text as text, with no sideways scroll', async ({ page, app: _ }) => {
  const health = {
    format_version: 3,
    state: 'running',
    active_reads: 0,
    active_writes: 0,
    read_queue_depth: 0,
    reserved_bytes: 0,
    scheduler_id: 1,
    config_fingerprint: 1,
    storage_engine: 'x'.repeat(64),
    schema_version: 5,
    build_version: MARKUP,
    storage_health: { state: 'healthy' },
    memory_pressure: 'clear',
    readiness: 'ready',
    reasons: [],
    generation: 1,
    holds: [],
  };
  await page.route('**/health', (route) => route.fulfill({ json: health }));
  const unavailable = (metric: string, reason: string) =>
    `store_metric_unavailable{metric="${metric}",series="",reason="${reason}"} 1\n`;
  const body = unavailable('store_wal_bytes', LONG) + unavailable('store_physical_bytes', MARKUP);
  await page.route('**/metrics', (route) => route.fulfill({ body }));
  await rail(page, 'Admin').click();
  await expect(fact(page, 'Version')).toHaveText(MARKUP);
  await expect(fact(page, 'On disk')).toContainText(MARKUP);
  await expect(fact(page, 'Write-ahead log')).toContainText(LONG);
  await expect(page.locator('.overview img')).toHaveCount(0);
  for (const width of [800, 320]) {
    await page.setViewportSize({ width, height: 700 });
    const over = await page.evaluate(() =>
      [document.documentElement, ...document.querySelectorAll('.admin, main.admin-page')]
        .filter((element) => element.scrollWidth > element.clientWidth)
        .map((element) => `${element.tagName}.${element.className}`),
    );
    expect(over, `${width} wide`).toEqual([]);
  }
});
