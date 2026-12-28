import { posix } from 'node:path';
import { EDGES } from './policy.ts';
import { bare, literalText, markupTags, type Node, propertyName, syntaxNodes } from './source.ts';

const REQUEST_APIS = new Set([
  ...['fetch', 'XMLHttpRequest', 'WebSocket', 'EventSource', 'sendBeacon'],
  ...['WebTransport', 'fetchLater', 'importScripts'],
]);
/** The global objects, and the ways from one window to another. */
const GLOBAL_OBJECTS = new Set([
  ...['window', 'self', 'globalThis', 'navigator'],
  ...['parent', 'top', 'opener', 'frames', 'defaultView', 'contentWindow'],
]);
const WORKERS = new Set(['Worker', 'SharedWorker']);
const ABSOLUTE = /^([a-z][a-z0-9+.-]*:|\/\/)/i;
/** Any subpath of the layout package: each leads to its own worker, built from a `blob:` address. */
const BLOB_WORKER = /^graphology-layout-forceatlas2\//;
const IMPORTS = new Set([
  'ImportDeclaration',
  'ExportNamedDeclaration',
  'ExportAllDeclaration',
  'ImportExpression',
  'TSImportType',
]);

const nameOf = (value: unknown): string | undefined => {
  const node = bare(value);
  if (node?.type === 'Identifier') return node.name as string;
  if (node?.type === 'MemberExpression') return propertyName(node.property, node.computed);
  return undefined;
};

const isImportMeta = (value: unknown, property: string) => {
  const node = bare(value);
  return (
    node?.type === 'MemberExpression' &&
    (node.object as Node).type === 'MetaProperty' &&
    propertyName(node.property, node.computed) === property
  );
};

const isModuleUrl = (value: unknown) => {
  const node = bare(value);
  return (
    node?.type === 'NewExpression' &&
    nameOf(node.callee) === 'URL' &&
    isImportMeta((node.arguments as Node[])[1], 'url')
  );
};

/** What the HTML of an application or package may be made of; each other element can name a file. */
const ELEMENTS = new Set(['html', 'head', 'meta', 'title', 'body', 'div', 'script', 'link']);
const THROUGH_MODULES = /(^|\/)node_modules(\/|$)/i;
/** What CSS Modules take in by, none of which is read here. */
const CSS_MODULES = /@value\b|:(import|export)\b|\bcompose(s|-with)\s*:[^;}]*\bfrom\b/i;

/** What a style sheet names, comments aside; `image-set` comes back as itself. */
function styleReferences(css: string): string[] {
  const named =
    /@import\s*(?:"([^"]*)"|'([^']*)')|\burl\(\s*(?:"([^"]*)"|'([^']*)'|([^"')]*?))\s*\)|\b(image-set)\(/gi;
  return [...css.replace(/\/\*[\s\S]*?\*\//g, ' ').matchAll(named)].map(
    ([, ...found]) => found.find((value) => value !== undefined) ?? '',
  );
}

/**
 * What `path` (relative to the workspace root) imports or uses that its folder may not. It follows
 * no values: what it cannot read is refused. It guards against mistakes, not a hostile author.
 */
export async function boundaryBreaches(path: string, source: string): Promise<string[]> {
  const own = /^(packages\/[^/]+|apps\/[^/]+|test-page)\//.exec(path)?.[1];
  const packaged = /^(apps|packages)\//.test(path);
  if (packaged && !EDGES[`${own}/package.json`]) return [`${path}: in no folder that EDGES knows`];
  if (!own) return [];
  const isWire = own === 'packages/wire';
  const isTest = path.startsWith(`${own}/test/`);
  // In the client one file makes requests; its tests stand in for the server.
  const mayRequest =
    path === 'packages/client/src/request.ts' || (own === 'packages/client' && isTest);
  const breaches: string[] = [];
  const breach = (what: string) => breaches.push(`${path}: ${what}`);

  const checkRelative = (specifier: string) => {
    // What pnpm links into `node_modules` is another folder's source.
    if (THROUGH_MODULES.test(specifier)) {
      return breach(`import through node_modules: ${specifier}`);
    }
    const target = posix.join(posix.dirname(path), specifier);
    if (!`${target}/`.startsWith(`${own}/`)) breach(`import leaves ${own}: ${specifier}`);
  };

  const checkImport = (specifier: string | undefined) => {
    if (specifier === undefined) return breach('import of a computed name');
    if (BLOB_WORKER.test(specifier)) return breach(`a worker from a blob: ${specifier}`);
    if (specifier.startsWith('.')) {
      checkRelative(specifier);
    } else if (isWire) {
      if (!(isTest && (specifier === 'vitest' || specifier.startsWith('node:')))) {
        breach(`wire imports ${specifier}`);
      }
    } else if (specifier.startsWith('/') || /^@grax\/[^/]+\//.test(specifier)) {
      breach(`deep or absolute import: ${specifier}`);
    } else if (own !== 'test-page') {
      // What the root has installed resolves from every folder: the manifest alone stops nothing.
      const name = specifier.split('/', specifier.startsWith('@') ? 2 : 1).join('/');
      const tool = isTest && (name === 'vitest' || name.startsWith('node:'));
      if (!tool && !EDGES[`${own}/package.json`]?.includes(name)) {
        breach(`${own} may not import ${specifier}`);
      }
    }
  };

  // The build reads a reference decoded; one that could be is refused rather than decoded here.
  const checkReference = (reference: string | undefined, absent: string) => {
    if (reference === undefined) breach(absent);
    else if (/[&%]/.test(reference)) breach(`encoded reference: ${reference}`);
    else checkImport(reference);
  };

  if (path.endsWith('.html')) {
    for (const { text, name, index, attributes } of markupTags(source)) {
      if (text === '<') breach(`unreadable markup: ${source.slice(index, index + 30)}`);
      if (name === '' || text.startsWith('</')) continue;
      const element = name.toLowerCase();
      if (packaged && !ELEMENTS.has(element)) breach(`element ${name}`);
      // Only a value in double quotes is taken as read.
      const named = (key: string) => attributes.find((attribute) => attribute.key === key);
      const quoted = (key: string) => (named(key)?.double ? named(key)?.value : undefined);
      if (element === 'script') checkReference(quoted('src'), 'inline script');
      if (element === 'link' && named('href')) {
        checkReference(quoted('href'), 'link that cannot be read');
      }
    }
    return breaches;
  }

  if (path.endsWith('.css')) {
    if (packaged && CSS_MODULES.test(source)) breach('CSS Modules are not supported');
    // A bare name may be a package's: only what says it is beside the sheet is followed.
    for (const reference of packaged ? styleReferences(source) : []) {
      if (!/^(\.\.?\/|#)/.test(reference) || /[\\%&]/.test(reference)) {
        breach(`style sheet may not name: ${reference}`);
      } else if (reference.startsWith('.')) checkRelative(reference);
    }
    return breaches;
  }

  // A member of a global object: a request API, or a name the check cannot read.
  const checkGlobal = (object: unknown, name: string | undefined) => {
    const global = nameOf(object) ?? '';
    if (mayRequest || !GLOBAL_OBJECTS.has(global)) return;
    if (name === undefined) breach(`computed member of ${global}`);
    else if (REQUEST_APIS.has(name)) breach(`request API ${name}`);
  };

  // TypeScript resolves a reference path against the file, with or without a leading dot.
  const reference = /^\s*\/\/\/\s*<reference\s[^>]*?\b(path|types)\s*=\s*["']([^"']*)["']/gm;
  for (const [, kind, target = ''] of source.matchAll(reference)) {
    if (kind === 'types') checkImport(target);
    else if (target.startsWith('/')) breach(`absolute reference: ${target}`);
    else checkRelative(target);
  }

  for (const node of await syntaxNodes(path, source)) {
    const args = node.arguments as Node[] | undefined;
    if (IMPORTS.has(node.type) && node.source) checkImport(literalText(node.source));
    if (node.type === 'CallExpression' && bare(node.callee)?.name === 'require') {
      checkImport(literalText(args?.[0]));
    }
    if (node.type === 'NewExpression' && WORKERS.has(nameOf(node.callee) ?? '')) {
      if (!isModuleUrl(args?.[0])) breach('worker entry is not new URL(..., import.meta.url)');
      else {
        const [entry] = (bare(args?.[0]) as Node).arguments as Node[];
        if (ABSOLUTE.test(literalText(entry) ?? '')) breach('worker entry is an absolute address');
      }
    }
    if (isModuleUrl(node)) {
      const target = literalText(args?.[0]);
      if (target === undefined) breach('module URL of a computed name');
      else if (target.startsWith('/')) {
        if (!target.startsWith('//')) breach(`root path in a module URL: ${target}`);
      } else if (!ABSOLUTE.test(target)) {
        // A test may read files beside the workspace, such as shared fixtures.
        const beside = posix.join(posix.dirname(path), target).startsWith('../');
        // Whatever it names beside the workspace, not by way of `node_modules`.
        if (!(isTest && beside) || THROUGH_MODULES.test(target)) checkRelative(target);
      }
    }
    if (node.type === 'MemberExpression') {
      checkGlobal(node.object, propertyName(node.property, node.computed));
      if (isImportMeta(node, 'glob')) breach('import.meta.glob');
    }
    // Only a declaration or an assignment has an object pattern under these names.
    const pattern = (node.id ?? node.left) as Node | undefined;
    if (pattern?.type === 'ObjectPattern') {
      for (const { type, key, computed } of pattern.properties as Node[]) {
        if (type === 'Property') checkGlobal(node.init ?? node.right, propertyName(key, computed));
      }
    }
  }
  return breaches;
}
