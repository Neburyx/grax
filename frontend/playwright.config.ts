import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: 'e2e',
  testMatch: '*.spec.ts',
  outputDir: '../target/frontend/test-results/browser',
  workers: 1,
  retries: 0,
  forbidOnly: true,
  use: { serviceWorkers: 'block' },
});
