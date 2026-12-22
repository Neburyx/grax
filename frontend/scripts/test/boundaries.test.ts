import { describe, expect, it } from 'vitest';
import { boundaryBreaches } from '../boundaries.ts';

const count = async (path: string, source: string) => (await boundaryBreaches(path, source)).length;

describe('imports', () => {
  it.each([
    "import '@grax/client';",
    "import 'vite';",
    "import 'node:fs';",
    "export * from '../../client/src/index.ts';",
    "import '../../../packages/client/src/index.ts';",
    "import './x/../../../client/src/index.ts';",
    "await import('@grax/client');",
    'await import(`../../client`);',
    'const name = "x"; await import(name);',
    "type T = import('@grax/client').T;",
    "require('@grax/client');",
    "import '/etc/x';",
    "import.meta.glob('../../client/**');",
    "import 'vitest';",
  ])('wire may not: %s', async (source) => {
    expect(await count('packages/wire/src/a.ts', source)).toBe(1);
  });

  it('lets wire use its own files, and its tests use the test runner', async () => {
    expect(await count('packages/wire/src/deep/a.ts', "import '../index.ts';")).toBe(0);
    expect(await count('packages/wire/test/a.test.ts', "import 'vitest'; import '../src/x';")).toBe(
      0,
    );
  });

  it.each([
    ['packages/client/src/a.ts', "import '../../wire/src/index.ts';"],
    ['packages/client/src/a.ts', "import '@grax/wire/src/index.ts';"],
    ['test-page/main.ts', "import '../packages/client/src/index.ts';"],
    ['test-page/main.ts', "await import('@grax/client/src/index.ts');"],
    ['test-page/index.html', '<script type="module" src="../packages/wire/src/index.ts"></script>'],
    ['test-page/index.html', '<script>fetch("/")</script>'],
  ])('refuses in %s: %s', async (path, source) => {
    expect(await count(path, source)).toBe(1);
  });

  it('lets client and the page import a package by name', async () => {
    expect(await count('packages/client/src/a.ts', "import '@grax/wire';")).toBe(0);
    expect(await count('test-page/main.ts', "import '@grax/client';")).toBe(0);
  });
});

describe('request APIs', () => {
  it.each([
    'window.fetch("/");',
    'self.WebSocket;',
    'globalThis["EventSource"];',
    'navigator.sendBeacon("/");',
    'new window.XMLHttpRequest();',
    'const { fetch: get } = globalThis;',
  ])('are refused outside client: %s', async (source) => {
    expect(await count('packages/wire/src/a.ts', source)).toBe(1);
    expect(await count('test-page/main.ts', source)).toBe(1);
    expect(await count('packages/client/src/a.ts', source)).toBe(0);
  });
});

describe('what the check cannot read', () => {
  const client = 'packages/client/src/a.ts';
  const wire = 'packages/wire/src/a.ts';
  const page = 'test-page/main.ts';

  it.each([
    [wire, "const method = 'fetch'; window[method]('/health');"],
    [page, "const method = 'fetch'; self[method]('/health');"],
    [wire, 'globalThis[name()];'],
    [page, "navigator['send' + 'Beacon']('/');"],
    [page, '(window as any)[name];'],
    [page, 'window.navigator[name];'],
    [wire, 'const { [name]: get } = globalThis;'],
    [client, "const path = '../../wire/src/index.ts'; await import(path);"],
    [page, 'await import(`./` + name);'],
    [client, 'require(path);'],
    [page, "new Worker(new URL('../packages/client/src/index.ts', import.meta.url));"],
    [client, "new SharedWorker(new URL('../../wire/src/index.ts', import.meta.url));"],
    [client, 'new Worker(entry);'],
    [client, "new window.Worker('./worker.ts');"],
    [client, "new Worker(new URL('https://example.test/w.js', import.meta.url));"],
    [client, 'new Worker(new URL(entry, import.meta.url));'],
    [client, "new URL('../../wire/src/index.ts', import.meta.url);"],
    [client, "new URL('/packages/wire/src/index.ts', import.meta.url);"],
    [wire, '/// <reference path="../../client/src/index.ts" />'],
    ['packages/wire/src/a.ts', '/// <reference types="node" />'],
    [client, '/// <reference types="@grax/wire/src/index.ts" />'],
    ['packages/wire/test/a.ts', "new URL('../../client/src/index.ts', import.meta.url);"],
  ])('is refused in %s: %s', async (path, source) => {
    expect(await count(path, source)).toBe(1);
  });

  it.each([
    [client, "new Worker(new URL('./worker.ts', import.meta.url), { type: 'module' });"],
    [client, "new URL('worker.ts', import.meta.url);"],
    [wire, "new URL('https://example.test/a', import.meta.url);"],
    [wire, "new URL('//example.test/a', import.meta.url);"],
    [wire, 'new URL(path, base);'],
    [wire, 'const row = data[key]; rows[0]; const { [key]: value } = data;'],
    [client, 'window[method];'],
    [wire, '/// <reference path="other.d.ts" />'],
    [client, '/// <reference types="node" />'],
    [wire, "reader.require(':'); options.fetch(); const { WebSocket } = kinds;"],
    ['packages/wire/test/a.ts', "import 'node:fs'; new URL('../../../../x', import.meta.url);"],
  ])('is allowed in %s: %s', async (path, source) => {
    expect(await count(path, source)).toBe(0);
  });
});
