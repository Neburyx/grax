import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vite';
import { provenance } from './scripts/provenance.ts';

const at = (path: string) => fileURLToPath(new URL(path, import.meta.url));

const record = provenance(at('.'));

export default defineConfig({
  root: at('test-page'),
  cacheDir: at('node_modules/.vite'),
  // Nothing reaches the output except through the build, where it is recorded.
  publicDir: false,
  plugins: [record.main],
  worker: { plugins: record.worker },
  build: {
    outDir: at('../target/frontend/dist'),
    emptyOutDir: false,
    modulePreload: { polyfill: false },
    assetsInlineLimit: 0,
  },
});
