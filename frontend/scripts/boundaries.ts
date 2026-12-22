import { posix } from 'node:path';
import { bare, literalText, type Node, propertyName, syntaxNodes } from './source.ts';

const REQUEST_APIS = new Set(['fetch', 'XMLHttpRequest', 'WebSocket', 'EventSource', 'sendBeacon']);
const GLOBAL_OBJECTS = new Set(['window', 'self', 'globalThis', 'navigator']);
const WORKERS = new Set(['Worker', 'SharedWorker']);
const ABSOLUTE = /^([a-z][a-z0-9+.-]*:|\/\/)/i;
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

/**
 * What `path` (relative to the workspace root) imports or uses that its folder may not. It follows
 * no values: what it cannot read is refused. It guards against mistakes, not a hostile author.
 */
export async function boundaryBreaches(path: string, source: string): Promise<string[]> {
  const own = /^(packages\/[^/]+|test-page)\//.exec(path)?.[1];
  if (!own) return [];
  const isWire = own === 'packages/wire';
  const isTest = path.startsWith(`${own}/test/`);
  const mayRequest = !isWire && own !== 'test-page';
  const breaches: string[] = [];
  const breach = (what: string) => breaches.push(`${path}: ${what}`);

  const checkRelative = (specifier: string) => {
    const target = posix.join(posix.dirname(path), specifier);
    if (!`${target}/`.startsWith(`${own}/`)) breach(`import leaves ${own}: ${specifier}`);
  };

  const checkImport = (specifier: string | undefined) => {
    if (specifier === undefined) return breach('import of a computed name');
    if (specifier.startsWith('.')) {
      checkRelative(specifier);
    } else if (isWire) {
      if (!(isTest && (specifier === 'vitest' || specifier.startsWith('node:')))) {
        breach(`wire imports ${specifier}`);
      }
    } else if (specifier.startsWith('/') || /^@grax\/[^/]+\//.test(specifier)) {
      breach(`deep or absolute import: ${specifier}`);
    }
  };

  if (path.endsWith('.html')) {
    for (const [, attributes] of source.matchAll(/<script\b([^>]*)>/gi)) {
      const src = /\ssrc="([^"]*)"/.exec(attributes ?? '')?.[1];
      if (src === undefined) breach('inline script');
      else checkImport(src);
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
        if (!(isTest && beside)) checkRelative(target);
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
