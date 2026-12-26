import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vitest/config';

/** Tests that read the server's wire fixtures. */
const FIXTURES = [
  'packages/*/test/fixtures/**/*.test.ts',
  'apps/*/test/fixtures/**/*.test.ts',
  'scripts/test/fixtures/**/*.test.ts',
];

export default defineConfig({
  root: fileURLToPath(new URL('.', import.meta.url)),
  test: {
    allowOnly: false,
    retry: 0,
    // No test is about how fast the machine is, and it may be loaded.
    testTimeout: 60_000,
    hookTimeout: 120_000,
    expect: { poll: { timeout: 60_000 } },
    projects: [
      {
        extends: true,
        test: {
          name: 'unit',
          include: [
            'packages/*/test/**/*.test.ts',
            'apps/*/test/**/*.test.ts',
            'scripts/test/**/*.test.ts',
            'test-page/test/**/*.test.ts',
          ],
          exclude: FIXTURES,
        },
      },
      { extends: true, test: { name: 'fixtures', include: FIXTURES } },
    ],
  },
});
