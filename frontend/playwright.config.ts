import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: 'e2e',
  testMatch: '*.spec.ts',
  outputDir: '../target/frontend/test-results/browser',
  workers: 1,
  retries: 0,
  // Long enough for a loaded machine: a wait is for what is seen, and no case is to fail for speed.
  timeout: 120_000,
  expect: { timeout: 30_000 },
  forbidOnly: true,
  use: { serviceWorkers: 'block' },
});
