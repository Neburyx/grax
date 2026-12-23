import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vite';
import { devProxy } from './scripts/dev-proxy.ts';
import { provenance } from './scripts/provenance.ts';

const at = (path: string) => fileURLToPath(new URL(path, import.meta.url));

const record = provenance(at('.'));

export default defineConfig({
  root: at('test-page'),
  cacheDir: at('node_modules/.vite'),
  // Nothing reaches the output except through the build, where it is recorded.
  publicDir: false,
  // The database server's own default address.
  plugins: [record.main, devProxy('http://127.0.0.1:8080')],
  worker: { format: 'es', plugins: record.worker },
  build: {
    outDir: at('../target/frontend/dist'),
    emptyOutDir: false,
    modulePreload: { polyfill: false },
    assetsInlineLimit: 0,
  },
});
