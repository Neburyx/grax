import {
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  existsSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import { build, createServer } from 'vite';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { licenceProblems } from '../policy.ts';
import {
  type BuildRecord,
  noticeProblems,
  notices,
  provenance,
  recordProblems,
  shippedPackages,
} from '../provenance.ts';
import { REPOSITORY } from '../repository.ts';

// A small project of its own, with every way a package gets into a build.
let folder = '';
const store = 'node_modules/.pnpm';
const locked: string[] = [];

function write(path: string, text: string): void {
  mkdirSync(dirname(join(folder, path)), { recursive: true });
  writeFileSync(join(folder, path), text);
}

/** Installed as pnpm does it: in the store, linked by name, and in the lock. */
function addPackage(name: string, files: Record<string, string>): void {
  const license = name === 'weak' ? 'MPL-2.0' : 'MIT';
  // Only a style sheet resolver can enter through this.
  const exports = name === 'styles' ? { '.': { style: './sheet.css' } } : undefined;
  const home = `${store}/${name}@1.0.0/node_modules/${name}`;
  const manifest = { name, version: '1.0.0', license, exports };
  write(`${home}/package.json`, JSON.stringify(manifest));
  write(`${home}/LICENSE`, `licence of ${name}`);
  for (const [path, text] of Object.entries(files)) write(`${home}/${path}`, text);
  symlinkSync(join(folder, home), join(folder, 'node_modules', name));
  locked.push(`  ${name}@1.0.0:\n    resolution: {integrity: sha512-x==}\n`);
}

const writeLock = () =>
  write('pnpm-lock.yaml', `\npackages:\n\n${locked.join('\n')}\nsnapshots:\n`);

let record: BuildRecord;
let written = '';

beforeAll(async () => {
  const results = join(REPOSITORY, 'target/frontend/test-results');
  mkdirSync(results, { recursive: true });
  // The bundler names modules by their real paths.
  folder = realpathSync(mkdtempSync(join(results, 'provenance-')));
  mkdirSync(join(folder, 'node_modules'));
  addPackage('esm', { 'index.js': 'export const inlined = 7;' });
  addPackage('common', { 'index.js': 'module.exports = () => 1;' });
  addPackage('styles', { 'sheet.css': '@import "weak/more.css"; a { color: blue }' });
  addPackage('weak', { 'more.css': 'b { color: red }', 'a b.css': 'i { color: red }' });
  addPackage('threaded', { 'index.js': 'self.postMessage(1);' });
  addPackage('vite', {});
  addPackage('rolldown', {});
  writeLock();
  write('test-page/index.html', '<script type="module" src="./main.js"></script>');
  write(
    'test-page/main.js',
    `import { inlined } from 'esm';
import common from 'common';
import './page.css';
new Worker(new URL('./worker.js', import.meta.url), { type: 'module' });
console.log(inlined, common(), await import('./later.js'));`,
  );
  write(
    'test-page/page.css',
    '/* @import "no.css"; */ @import"styles";@import "./more.pcss"; b { background: url(./dot.png) }',
  );
  write('test-page/dot.png', 'x');
  write('test-page/more.pcss', '@import "weak/a b.css";');
  write('test-page/worker.js', "import 'threaded';");
  write('test-page/later.js', "import './later.css'; export const later = 1;");
  write('test-page/later.css', 'u { color: red }');
  const { main, worker } = provenance(folder);
  // As a run of the build stage leaves it.
  write('out/build-id', 'before');
  await build({
    configFile: false,
    logLevel: 'silent',
    root: join(folder, 'test-page'),
    publicDir: false,
    plugins: [main],
    worker: { plugins: worker, format: 'es' },
    build: {
      outDir: join(folder, 'out/dist'),
      assetsInlineLimit: 0,
      modulePreload: { polyfill: false },
    },
  });
  record = JSON.parse(readFileSync(join(folder, 'out/provenance.json'), 'utf8')) as BuildRecord;
  written = readFileSync(join(folder, 'out/dist/THIRD-PARTY-NOTICES.txt'), 'utf8');
});

afterAll(() => {
  if (folder) rmSync(folder, { recursive: true, force: true });
});

it('takes the build id away when a build begins, and only then', async () => {
  expect(existsSync(join(folder, 'out/build-id'))).toBe(false);
  write('out/build-id', 'written');
  const server = await createServer({
    configFile: false,
    logLevel: 'silent',
    root: join(folder, 'test-page'),
    cacheDir: join(folder, '.vite'),
    optimizeDeps: { noDiscovery: true },
    plugins: [provenance(folder).main],
    build: { outDir: join(folder, 'out/dist') },
    server: { port: 0 },
  });
  try {
    await server.listen();
  } finally {
    await server.close();
  }
  expect(existsSync(join(folder, 'out/build-id'))).toBe(true);
});

describe('a real build', () => {
  const names = () => shippedPackages(folder, record.modules).packages.map(({ name }) => name);

  it('finds every shipped package and refuses nothing', () => {
    expect(shippedPackages(folder, record.modules).refused).toEqual([]);
    expect(names().sort()).toEqual([
      'common',
      'esm',
      'rolldown',
      'styles',
      'threaded',
      'vite',
      'weak',
    ]);
    const emitted = readdirSync(join(folder, 'out/dist'), { recursive: true, encoding: 'utf8' });
    const files = emitted.filter((path) => path !== 'assets');
    expect(files.filter((path) => path.endsWith('.css')).length).toBeGreaterThan(1);
    expect(recordProblems(folder, record, files)).toEqual([]);
    expect(record.emitted).toEqual(files.toSorted());
    expect(record.files.filter((path) => path.includes('worker'))).toHaveLength(1);
    expect(record.modules).toContain(`${store}/weak@1.0.0/node_modules/weak/a b.css`);
  });

  it('writes a notice with the licence text of each', () => {
    const { packages } = shippedPackages(folder, record.modules);
    expect(noticeProblems(written, packages)).toEqual([]);
    for (const name of names()) expect(written).toContain(`licence of ${name}`);
  });

  it('allows no build tool exception in a shipped package', () => {
    const { packages } = shippedPackages(folder, record.modules);
    expect(licenceProblems(packages, false)).toEqual(['licence not allowed: weak@1.0.0 MPL-2.0']);
  });
});

describe('the record', () => {
  it.each([
    'scripts/guard.ts',
    'scripts/dev-proxy.ts',
    'e2e/server.ts',
    'test-page/test/show.test.ts',
    'packages/wire/test/corpus.ts',
    'vite.config.ts',
    '../crates/a.js',
    'apps/x/test/a.ts',
    'apps/x/vite.config.ts',
    'apps/x/other.ts',
    'apps/x/index.html.ts',
    'apps/index.html',
  ])('refuses %s', (module) => {
    expect(shippedPackages(folder, [module]).refused).toHaveLength(1);
  });

  it('holds an application to its sources and what it declares', () => {
    const manifest = (path: string, name: string, dependencies: Record<string, string>) =>
      write(`${path}/package.json`, JSON.stringify({ name, dependencies }));
    manifest('apps/x', 'x', { a: 'workspace:*', esm: '1.0.0' });
    manifest('packages/a', 'a', { common: '1.0.0' });
    manifest('packages/b', 'b', {});
    const lock = readFileSync(join(folder, 'pnpm-lock.yaml'), 'utf8');
    write(
      'pnpm-lock.yaml',
      `${lock}\n  common@1.0.0:\n    dependencies:\n      weak: 1.0.0\n\n  esm@1.0.0: {}\n\n  weak@1.0.0: {}\n`,
    );
    const taken = [
      'apps/x/index.html',
      'apps/x/src/deep/a.css',
      'packages/a/src/index.ts',
      'node_modules/esm/index.js',
      'node_modules/weak/more.css',
      'virtual:vite/preload.js',
    ];
    const refused = [
      'test-page/plain.ts',
      'packages/b/src/index.ts',
      'node_modules/threaded/index.js',
    ];
    expect(shippedPackages(folder, taken, 'apps/x').refused).toEqual([]);
    expect(shippedPackages(folder, refused, 'apps/x').refused).toHaveLength(3);
    // One version resolved twice: neither is known to be the one that ships.
    const esm = 'esm@1.0.0(weak@1.0.0): {}\n\n  esm@1.0.0(weak@2.0.0): {}';
    write(
      'pnpm-lock.yaml',
      readFileSync(join(folder, 'pnpm-lock.yaml'), 'utf8').replace('esm@1.0.0: {}', esm),
    );
    expect(shippedPackages(folder, ['node_modules/esm/index.js'], 'apps/x').refused).toEqual([
      'two peer resolutions in the lock: esm@1.0.0',
    ]);
    // The test page is not an application's.
    expect(shippedPackages(folder, ['apps/x/src/main.tsx']).refused).toHaveLength(1);
    write('pnpm-lock.yaml', lock);
  });

  it('refuses a package that only sits in a node_modules folder, or is not locked', () => {
    write('test-page/node_modules/left/package.json', '{"name":"esm","version":"1.0.0"}');
    write(`${store}/extra@1.0.0/node_modules/extra/package.json`, '{"name":"extra"}');
    const modules = [
      'test-page/node_modules/left/index.js',
      `${store}/extra@1.0.0/node_modules/extra/index.js`,
    ];
    expect(shippedPackages(folder, modules).refused).toHaveLength(2);
    const lock = readFileSync(join(folder, 'pnpm-lock.yaml'), 'utf8');
    write('pnpm-lock.yaml', `---${lock}---\npackages:\n\nsnapshots:\n`);
    expect(shippedPackages(folder, ['node_modules/esm/index.js']).refused).toHaveLength(1);
    write('pnpm-lock.yaml', lock);
    expect(shippedPackages(folder, ['node_modules/esm/index.js']).refused).toEqual([]);
  });

  it('refuses any emitted file it has no origin for, and an empty record', () => {
    const known = { modules: ['test-page/main.js'], files: ['a.js'] };
    const emitted = ['a.js', 'index.html', 'b.js', 'b.css', 'b.png', 'sub/index.html'];
    expect(recordProblems(folder, known, emitted)).toHaveLength(4);
    expect(recordProblems(folder, { modules: [], files: [] }, [])).toHaveLength(1);
  });
});

describe('notices', () => {
  const used = { name: 'a', version: '1.0.0', license: 'MIT', texts: ['terms'], terms: true };
  const second = { ...used, name: 'b' };

  it('accepts what it renders, with and without packages', () => {
    expect(noticeProblems(notices([used]), [used])).toEqual([]);
    expect(noticeProblems(notices([]), [])).toEqual([]);
  });

  it.each([
    ['a missing notice', notices([]), [used]],
    ['a notice for nothing shipped', notices([used]), []],
    ['one copy of a shared text', notices([used, second]).replace(/terms\n$/, ''), [used, second]],
    ['a package without terms', notices([{ ...used, terms: false }]), [{ ...used, terms: false }]],
    ['an empty file', '', []],
  ])('refuses %s', (_, text, packages) => {
    expect(noticeProblems(text, packages)).not.toEqual([]);
  });

  it('takes no empty licence and no notice file as terms', () => {
    addPackage('blank', {});
    addPackage('noted', { NOTICE: 'thanks' });
    write(`${store}/blank@1.0.0/node_modules/blank/LICENSE`, ' ');
    rmSync(join(folder, `${store}/noted@1.0.0/node_modules/noted/LICENSE`));
    writeLock();
    const modules = ['node_modules/blank/a', 'node_modules/noted/a'];
    const { packages } = shippedPackages(folder, modules);
    expect(packages.map(({ terms }) => terms)).toEqual([false, false]);
  });
});
