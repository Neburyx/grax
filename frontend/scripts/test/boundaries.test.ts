import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import { boundaryBreaches } from '../boundaries.ts';
import { WORKSPACE } from '../repository.ts';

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
    'new self.WebTransport(url);',
    'window.fetchLater("/");',
    'self.importScripts("a.js");',
  ])('are refused outside the request function of client: %s', async (source) => {
    expect(await count('packages/wire/src/a.ts', source)).toBe(1);
    expect(await count('test-page/main.ts', source)).toBe(1);
    expect(await count('apps/browser/src/a.ts', source)).toBe(1);
    expect(await count('packages/client/src/a.ts', source)).toBe(1);
    expect(await count('packages/client/src/request.ts', source)).toBe(0);
    expect(await count('packages/client/src/deep/request.ts', source)).toBe(1);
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
    ['packages/client/src/request.ts', 'window[method];'],
    [wire, '/// <reference path="other.d.ts" />'],
    [wire, "reader.require(':'); options.fetch(); const { WebSocket } = kinds;"],
    ['packages/wire/test/a.ts', "import 'node:fs'; new URL('../../../../x', import.meta.url);"],
  ])('is allowed in %s: %s', async (path, source) => {
    expect(await count(path, source)).toBe(0);
  });
});

describe('the layout package', () => {
  const from = (path: string, name: string) => count(path, `import '${name}';`);

  it.each([
    'graphology-layout-forceatlas2/worker',
    'graphology-layout-forceatlas2/worker.js',
    'graphology-layout-forceatlas2/webworker',
    'graphology-layout-forceatlas2/helpers',
  ])('keeps its own worker out of every folder: %s', async (name) => {
    expect(await from('test-page/graph.ts', name)).toBe(1);
    expect(await from('packages/graph-view/src/a.ts', name)).toBe(1);
  });

  it('may be imported itself', async () => {
    expect(await from('test-page/graph.ts', 'graphology-layout-forceatlas2')).toBe(0);
  });
});

describe('applications and the packages for them', () => {
  const app = 'apps/browser/src/a.tsx';
  const language = 'packages/language/src/a.ts';
  const client = 'packages/client/src/a.ts';

  it.each([
    'window.fetch("/");',
    'self.WebSocket;',
    'globalThis["EventSource"];',
    'navigator.sendBeacon("/");',
    'new window.XMLHttpRequest();',
    'const { fetch: get } = globalThis;',
    'window[method];',
  ])('make no request: %s', async (source) => {
    expect(await count(app, source)).toBe(1);
    expect(await count(language, source)).toBe(1);
  });

  it.each([
    "import 'vite';",
    "import '@playwright/test';",
    "import 'node:fs';",
    "import 'vitest';",
    "import '@grax/client/src/index.ts';",
    "import '../../../../packages/client/src/index.ts';",
    'await import(name);',
    "import.meta.glob('./**');",
    '/// <reference types="node" />',
  ])('may not: %s', async (source) => {
    expect(await count(app, source)).toBe(1);
    expect(await count(language, source)).toBe(1);
  });

  it.each([
    ['packages/language/src/a.ts', "import 'react';"],
    ['packages/language/src/a.ts', "import '@grax/client';"],
    ['packages/graph-view/src/a.ts', "import 'react';"],
    ['packages/graph-view/src/a.ts', "import '@grax/client';"],
    ['packages/graph-view/src/a.ts', "import '@sigma/node-border';"],
    [app, "import 'sigma';"],
    ['apps/other/src/a.ts', "import 'react';"],
    ['apps/browser/index.html', '<script type="module" src="/src/main.tsx"></script>'],
    ['apps/browser/index.html', '<script type="module" src="vite"></script>'],
    ['apps/browser/index.html', '<script>go()</script>'],
    [client, "import 'vite';"],
    [client, "import 'node:fs';"],
    [client, "import 'react';"],
    [client, "import '@grax/client';"],
    [client, '/// <reference types="node" />'],
  ])('refuses in %s: %s', async (path, source) => {
    expect(await count(path, source)).toBe(1);
  });

  it.each([
    [app, "import '@grax/client'; import '@grax/language'; import '@grax/wire';"],
    [app, "import 'react'; import 'react-dom/client'; import 'react/jsx-runtime';"],
    [app, "import '@codemirror/commands'; export const a = <p>a</p>;"],
    [language, "import '@codemirror/state'; import '@codemirror/view'; import './b.ts';"],
    ['apps/browser/index.html', '<script type="module" src="./src/main.tsx"></script>'],
    ['apps/browser/test/a.test.ts', "import 'vitest'; import 'node:fs'; import '../src/a.ts';"],
    ['packages/client/src/request.ts', "import '@grax/wire'; fetch; window.fetch('/query');"],
    ['packages/client/test/a.test.ts', "import 'vitest'; import '@grax/wire';"],
    [app, "import '@grax/graph-view';"],
    ['packages/graph-view/src/a.ts', "import '@grax/wire'; import 'sigma/rendering';"],
    ['packages/graph-view/src/a.ts', "import 'graphology'; import 'graphology-types';"],
    ['packages/graph-view/src/a.ts', "import 'graphology-layout-forceatlas2';"],
  ])('is allowed in %s: %s', async (path, source) => {
    expect(await count(path, source)).toBe(0);
  });

  it.each([
    "window.parent.fetch('/health');",
    "parent.fetch('/health');",
    "top.fetch('/health');",
    "window.opener.fetch('/health');",
    'frames.fetch;',
    "document.defaultView?.fetch('/health');",
    'new frame.contentWindow.WebSocket(url);',
    'const { fetch: get } = window.top;',
  ])('make no request by way of another window: %s', async (source) => {
    expect(await count(app, source)).toBe(1);
    expect(await count(language, source)).toBe(1);
  });

  const sheet = 'apps/browser/src/theme/a.css';
  const page = 'apps/browser/index.html';

  it.each([
    [sheet, "@import '../../../../packages/language/src/theme.css';"],
    [sheet, '@import url(../../../../packages/language/src/theme.css);'],
    [sheet, '@IMPORT"@codemirror/view";'],
    [sheet, "@import 'other.css';"],
    [sheet, 'a { b: url("../../../x.png") }'],
    [sheet, 'a { b: url( /x.png ) }'],
    [sheet, "a { b: url('./%2e%2e/x.png') }"],
    [sheet, 'a { b: url(data:,x) }'],
    [sheet, "a { b: image-set('./a.png' 1x) }"],
    [sheet, ".a { compose-with: b from '../../../../packages/language/src/b.css'; }"],
    [page, '<link rel="stylesheet" href="../../packages/language/src/a.css">'],
    [page, '<link href="./&#46;&#46;/a.css" rel="stylesheet">'],
    [page, "<link rel=stylesheet href='./a.css'>"],
    [page, '<style>@import "x";</style>'],
    [
      page,
      '<script type="module" src="./&#46;&#46;/&#46;&#46;/packages/client/src/index.ts"></script>',
    ],
    [page, '<script type="module" src="./%2e%2e/%2e%2e/a.ts"></script>'],
    ['apps/browser/src/a.ts', "import '../../../packages/language/src/theme.css';"],
    ['apps/browser/src/a.ts', "import 'vite/client.css';"],
    ['apps/shared.tsx', "import 'vite';"],
    ['apps/shared.tsx', ''],
    ['packages/a.ts', ''],
    ['packages/other/src/a.ts', 'export const a = 1;'],
    ['apps/other/src/a.css', ''],
    ['apps/browser/src/a.ts', "import '../node_modules/@grax/client/src/outcome.ts';"],
    ['apps/browser/src/a.ts', "new URL('../Node_Modules/x.js', import.meta.url);"],
    [sheet, "@import '../../node_modules/@grax/language/src/a.css';"],
    [page, '<script type="module" src="./node_modules/@grax/client/src/index.ts"></script>'],
    [page, '<link rel="preload" as="style" href="../../packages/language/src/theme.css">'],
    [page, '<link rel="modulepreload" href="./&#46;&#46;/a.ts">'],
    [page, '<link rel="icon" href="/a.png">'],
    [page, '<link rel="anything" HREF="../../a.css">'],
    [
      page,
      '<link rel="stylesheet" media="(width > 600px)" href="../../packages/language/src/theme.css">',
    ],
    [page, '<script data-a=">" src="../../packages/client/src/index.ts"></script>'],
    [page, '<div title=">"><img src="./a.png">'],
    [page, '<link href="./a.css'],
    [
      'apps/browser/test/a.test.ts',
      "new URL('../../../../frontend/node_modules/@grax/client/src/outcome.ts', import.meta.url);",
    ],
    [page, '<img src="../../x.png">'],
    [page, '<video poster="./a.png">'],
    [sheet, '@value palette: "../../../packages/language/src/theme.module.css";'],
    [sheet, ':import("./b.css") { a: b; }'],
    [sheet, ':export { a: b; }'],
    [sheet, '.a { composes: b from global; }'],
  ])('refuses the reference or the place in %s: %s', async (path, source) => {
    expect(await count(path, source)).toBe(1);
  });

  it.each([
    [sheet, "@import './b.css'; @import url('../b.css'); a { b: url(./a.woff2); c: url(#g) }"],
    [sheet, "/* @import 'vite'; */ a { content: 'from here' } @keyframes k { from { a: 1 } }"],
    [page, '<!doctype html><html lang="en"><head><meta charset="utf-8"><title>a</title></head>'],
    [page, '<body><div id="root"></div><link rel="stylesheet" href="./src/a.css"></body></html>'],
    ['apps/browser/src/a.ts', "import './a.css'; import '@codemirror/view/a.css';"],
  ])('allows the reference in %s: %s', async (path, source) => {
    expect(await count(path, source)).toBe(0);
  });

  it('have a bare request name refused by the linter, as wire and the test page have', () => {
    // With no application there is no file for the linter to refuse; its list is what is held.
    const { overrides } = JSON.parse(readFileSync(join(WORKSPACE, 'biome.json'), 'utf8'));
    expect(overrides.map(({ includes }: { includes: string[] }) => includes)).toEqual([
      ['packages/**', '!packages/client/src/request.ts', 'apps/**', 'test-page/**'],
    ]);
  });
});
