import { fileURLToPath } from 'node:url';
import { defineConfig } from 'vite';

const at = (path: string) => fileURLToPath(new URL(path, import.meta.url));

export default defineConfig({
  root: at('test-page'),
  cacheDir: at('node_modules/.vite'),
  build: {
    outDir: at('../target/frontend/dist'),
    emptyOutDir: false,
    modulePreload: { polyfill: false },
  },
});
