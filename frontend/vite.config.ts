import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vite';
import { devProxy } from './scripts/dev-proxy.ts';
import { APP } from './scripts/outputs.ts';
import { provenance } from './scripts/provenance.ts';

const at = (path: string) => fileURLToPath(new URL(path, import.meta.url));

const record = provenance(at('.'), 'apps/browser');

/** The application: what is shipped. */
export default defineConfig({
  root: at('apps/browser'),
  cacheDir: at('node_modules/.vite'),
  // Nothing reaches the output except through the build, where it is recorded.
  publicDir: false,
  // The database server's own default address.
  plugins: [record.main, devProxy('http://127.0.0.1:8080')],
  worker: { format: 'es', plugins: record.worker },
  build: {
    outDir: APP,
    emptyOutDir: false,
    modulePreload: { polyfill: false },
    assetsInlineLimit: 0,
  },
});
