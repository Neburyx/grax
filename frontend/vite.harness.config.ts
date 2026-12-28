import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vite';
import { devProxy } from './scripts/dev-proxy.ts';
import { HARNESS } from './scripts/outputs.ts';
import { provenance } from './scripts/provenance.ts';

const at = (path: string) => fileURLToPath(new URL(path, import.meta.url));

const record = provenance(at('.'));

/** The test page, which the browser tests drive; it is not shipped. */
export default defineConfig({
  root: at('test-page'),
  cacheDir: at('node_modules/.vite'),
  publicDir: false,
  // The database server's own default address.
  plugins: [record.main, devProxy('http://127.0.0.1:8080')],
  worker: { format: 'es', plugins: record.worker },
  build: {
    outDir: HARNESS,
    emptyOutDir: false,
    modulePreload: { polyfill: false },
    assetsInlineLimit: 0,
    // The second page is the control for the editor's styles, the third the drawing engine's.
    rolldownOptions: {
      input: ['index', 'plain', 'graph'].map((page) => at(`test-page/${page}.html`)),
    },
  },
});
