import { extname } from 'node:path';
import { NOTICES } from './provenance.ts';
import { bare, literalText, markupTags, type Node, propertyName, syntaxNodes } from './source.ts';

/** A URL that leaves the page's own files. A bare scheme, as in `'http://' + host`, names none. */
const EXTERNAL =
  /^((https?|wss?|ftp):[\\/]*[^\\/]|[\\/]{2}(\[|localhost|[\w-]+\.\w)|file:.|data:[\w.+/-]*[;,=]|blob:.)/i;
/** Strings that name something and are never loaded. */
const NAMES = new Set([
  'http://www.w3.org/1998/Math/MathML',
  'http://www.w3.org/1999/xhtml',
  'http://www.w3.org/1999/xlink',
  'http://www.w3.org/2000/svg',
  'http://www.w3.org/2000/xmlns/',
  'http://www.w3.org/XML/1998/namespace',
  'https://react.dev/errors/',
]);
/**
 * What `react-dom` writes into a `javascript:` address it has blocked, and into a form to say that it
 * was submitted wrongly. Each passes only where `react-dom` holds it: see `reactsOwn`.
 */
const REACT_BLOCKED =
  "javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')";
const REACT_SUBMITTED =
  "javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')";
const TELEMETRY = new Set(['sendBeacon', 'gtag', 'fbq', 'dataLayer', 'posthog', 'mixpanel']);
const ELEMENTS = new Set(['style', 'base', 'iframe', 'frame', 'object', 'embed']);

/** Binary files that refer to nothing, with the bytes each starts with. */
export const INERT: Record<string, { type: string; magic: Buffer }> = {
  '.png': { type: 'image/png', magic: Buffer.from('89504e470d0a1a0a', 'hex') },
  '.woff2': { type: 'font/woff2', magic: Buffer.from('wOF2') },
};
/** Attributes holding text for people, where a character reference cannot hide a URL. */
const TEXT = /^(alt|title|placeholder|label|value|content|name|id|class|(aria|data)-[\w-]+)$/;

/** As a URL parser reads it. */
const asRead = (value: string) => value.replace(/[\t\n\r]/g, '').replace(/^[\0- ]+/, '');
const external = (value: string) => EXTERNAL.test(asRead(value));
/** In markup and style sheets every value may be a URL, so any two leading slashes name a host. */
const linked = (value: string) => external(value) || /^[\\/]{2}/.test(asRead(value));

/** Delimits first and decodes afterwards, so that an escaped quote ends nothing. */
function styleProblems(css: string): string[] {
  const tokens =
    /\/\*[\s\S]*?\*\/|@namespace(?:\s+[\w-]+)?\s+(?:url\(\s*)?["']?([^"'()\s;]+)["']?\s*\)?\s*;|"((?:\\[\s\S]|[^"\\\n])*)"|'((?:\\[\s\S]|[^'\\\n])*)'|url\(\s*(?!["'\s])((?:\\[\s\S]|[^\\)])*)\)|(\\(?:[\da-f]{1,6}\s?|[\s\S]))|["']/gi;
  const decode = (text: string) =>
    text.replace(/\\([\da-f]{1,6})\s?|\\([\s\S])/gi, (_, hex, char) =>
      hex ? String.fromCodePoint(Math.min(Number.parseInt(hex, 16), 0x10ffff)) : char,
    );
  const problems: string[] = [];
  for (const [token, namespace, double, single, plain, escaped] of css.matchAll(tokens)) {
    const value = double ?? single ?? plain;
    if (token === '"' || token === "'") problems.push('unreadable string');
    else if (namespace !== undefined && !NAMES.has(namespace)) {
      problems.push(`external reference ${namespace}`);
    } else if (escaped !== undefined && /[a-z]/i.test(decode(escaped))) {
      problems.push(`escaped letter ${escaped}`);
    } else if (value !== undefined && linked(decode(value))) {
      problems.push(`external reference ${decode(value)}`);
    }
  }
  return problems;
}

const barred = (url: string) => linked(url) || /^javascript:/i.test(asRead(url));

/** What a source set may not load. A data URL is looked for before commas take it apart. */
function barredSources(value: string): string[] {
  if (/(^|[\0- ,])(data|blob):/i.test(asRead(value))) return [value];
  return value.split(/[\s,]+(?=\S)/).filter(barred);
}

function attributeProblems(element: string, name: string, value: string): string[] {
  if (name === 'xmlns' || name.startsWith('xmlns:')) return [];
  if (name.startsWith('on')) return [`inline handler ${name}`];
  if (['style', 'srcdoc', 'http-equiv'].includes(name)) return [`inline ${name}`];
  if (!TEXT.test(name) && /&(?!amp;)/.test(value)) return [`character reference in ${name}`];
  const urls = /srcset$/.test(name)
    ? barredSources(value)
    : (name === 'ping' ? value.split(/\s+/) : [value]).filter(barred);
  return [
    ...urls.map((url) => `external reference in ${element} ${name}: ${url}`),
    ...(/url\(/i.test(value) ? styleProblems(value) : []),
  ];
}

/** Reads tags strictly: what it cannot read is refused, not skipped. */
function markupProblems(text: string): string[] {
  const problems: string[] = [];
  for (const { text: tag, name, index, attributes } of markupTags(text)) {
    if (tag === '<') problems.push(`unreadable markup: ${text.slice(index, index + 30)}`);
    if (name === '' || tag.startsWith('</')) continue;
    const element = name.toLowerCase().split(':').at(-1) ?? '';
    if (ELEMENTS.has(element)) problems.push(`refused element ${element}`);
    const found = new Set<string>();
    for (const { key, value } of attributes) {
      found.add(key);
      problems.push(...attributeProblems(element, key, value));
    }
    if (element !== 'script') continue;
    const body = text.slice(index + tag.length).split(/<\/script/i)[0] ?? '';
    if (!found.has('src') || body.trim() !== '') problems.push('inline script');
  }
  return problems;
}

const calledName = (value: unknown): string | undefined => {
  const node = bare(value);
  if (node?.type === 'Identifier') return node.name as string;
  if (node?.type === 'SequenceExpression') {
    return calledName((node.expressions as Node[]).at(-1));
  }
  return node?.type === 'MemberExpression' ? propertyName(node.property, node.computed) : undefined;
};

/** The literal text an expression begins with. */
function beginning(value: unknown): string | undefined {
  const node = bare(value);
  if (node?.type === 'BinaryExpression') return beginning(node.left);
  if (node?.type !== 'TemplateLiteral') return literalText(node);
  return (node.quasis as { value: { cooked?: string } }[])[0]?.value.cooked;
}

const LOADERS = /^(fetch|Worker|SharedWorker|WebSocket|EventSource|importScripts|open|URL)$/;

/** What a node names as something to load. */
function loaded(node: Node): unknown[] {
  if (/^(Import|Export\w+)(Expression|Declaration)$/.test(node.type)) return [node.source];
  if (node.type === 'AssignmentExpression') {
    const left = node.left as Node;
    const target = calledName(left);
    return /^(src|href)$/.test(target ?? '') && left.type === 'MemberExpression'
      ? [node.right]
      : [];
  }
  if (node.type !== 'CallExpression' && node.type !== 'NewExpression') return [];
  const callee = calledName(node.callee) ?? '';
  const operands = node.arguments as Node[];
  if (callee === 'setAttribute') {
    return /^(src|href)$/i.test(literalText(operands[0]) ?? '') ? [operands[1]] : [];
  }
  if (!LOADERS.test(callee)) return [];
  // `open` takes the method first; `importScripts` takes any number of files.
  if (callee === 'open') return operands.slice(0, 2);
  return callee === 'importScripts' ? operands : operands.slice(0, 1);
}

/** The value a node gives a source set, by property or by attribute. */
function sourceSet(node: Node): unknown {
  const named = /^(image)?srcset$/i;
  if (node.type === 'AssignmentExpression') {
    const left = node.left as Node;
    const member = left.type === 'MemberExpression' && named.test(calledName(left) ?? '');
    return member ? node.right : undefined;
  }
  if (node.type !== 'CallExpression' || calledName(node.callee) !== 'setAttribute')
    return undefined;
  const [attribute, value] = node.arguments as Node[];
  return named.test(literalText(attribute) ?? '') ? value : undefined;
}

const executable = (value: string) => /^javascript:/i.test(asRead(value));

const plainMember = (value: unknown, name?: string) => {
  const node = bare(value);
  return node?.type === 'MemberExpression' &&
    !node.computed &&
    (name === undefined || propertyName(node.property, false) === name)
    ? node
    : undefined;
};

/**
 * The ways `Function` may be named, none of which can call it: after `instanceof`, before
 * `.prototype.toString`, and before `.prototype.` and a written name other than `constructor`,
 * which would lead back to it. The `events` package calls through `Function.prototype.apply`.
 */
function inertFunction(node: Node): unknown[] {
  if (node.type === 'BinaryExpression' && node.operator === 'instanceof') return [node.right];
  if (node.type !== 'MemberExpression') return [];
  const name = propertyName(node.property, node.computed);
  const prototype = bare(node.object);
  if (prototype?.type !== 'MemberExpression') return [];
  if (propertyName(prototype.property, prototype.computed) !== 'prototype') return [];
  if (name === 'toString') return [prototype.object];
  const own = bare(prototype.object);
  const written = plainMember(node) && plainMember(prototype) && name !== 'constructor';
  return written && own?.type === 'Identifier' && own.name === 'Function' ? [own] : [];
}

const SCRIPT_TYPE = /(java|ecma)script/i;

/**
 * Whether these are the parts of the one script in a blob that is known and let be: `createWorker`
 * of the layout package, which its synchronous entry brings in and nothing calls. It wraps a
 * function's text in `(` and `).call(this);`. The policy refuses such a worker if one is started.
 */
function knownBuilder(value: unknown): boolean {
  const array = bare(value);
  const elements = array?.type === 'ArrayExpression' ? (array.elements as Node[]) : [];
  // By length: a hole is an element that is nothing.
  const [only] = elements;
  if (elements.length !== 1 || !only) return false;
  const sum = bare(only);
  if (sum?.type !== 'BinaryExpression' || literalText(sum.right) !== ').call(this);') return false;
  const left = bare(sum.left);
  return (
    left?.type === 'BinaryExpression' &&
    literalText(left.left) === '(' &&
    bare(left.right)?.type === 'Identifier'
  );
}

/**
 * A blob that says it holds a script: the source of a worker that no file holds. It sees only a type
 * written there as text: not a blob with no type, nor one whose type or options are held in a name.
 */
function scriptBlob(node: Node): boolean {
  if (node.type !== 'NewExpression' || calledName(node.callee) !== 'Blob') return false;
  const [parts, options] = node.arguments as Node[];
  const object = bare(options);
  if (object?.type !== 'ObjectExpression') return false;
  const typed = (object.properties as Node[]).some(
    (property) =>
      property.type === 'Property' &&
      propertyName(property.key, property.computed) === 'type' &&
      SCRIPT_TYPE.test(literalText(property.value) ?? ''),
  );
  return typed && !knownBuilder(parts);
}

/**
 * The two places where `react-dom` holds its strings: what a function returns when the test holds,
 * and the value of an attribute whose name it was handed.
 */
function reactsOwn(node: Node): unknown[] {
  const place = (value: unknown, text: string) => {
    const held = bare(value);
    if (!held || literalText(held) !== text) return [];
    return held.type === 'TemplateLiteral' ? (held.quasis as Node[]) : [held];
  };
  if (node.type === 'ReturnStatement') {
    const returned = bare(node.argument);
    return returned?.type === 'ConditionalExpression'
      ? place(returned.consequent, REACT_BLOCKED)
      : [];
  }
  if (node.type !== 'CallExpression' || calledName(node.callee) !== 'setAttribute') return [];
  const [name, value, more] = node.arguments as Node[];
  return more || literalText(name) !== undefined ? [] : place(value, REACT_SUBMITTED);
}

/** `react-dom` asks by this whether the browser knows the input event; it handles nothing. */
const inputProbe = (operands: Node[]) =>
  operands.length === 2 &&
  literalText(operands[0]) === 'oninput' &&
  literalText(operands[1]) === 'return;';

function nodeProblems(node: Node, inert: Set<unknown>, own: Set<unknown>): string[] {
  // What is loaded gets the whole rule: nothing there is only a name.
  const single = loaded(node).map((value) => beginning(value) ?? '');
  const refused = [...single.filter(barred), ...barredSources(beginning(sourceSet(node)) ?? '')];
  if (refused.length > 0) return refused.map((url) => `external reference loaded: ${url}`);
  const name = node.type === 'Identifier' ? (node.name as string) : undefined;
  const member =
    node.type === 'MemberExpression' ? propertyName(node.property, node.computed) : undefined;
  if (name === 'eval' || member === 'eval') return ['eval'];
  // Anything that holds it can call it, so naming it is enough.
  if (name === 'Function' && !inert.has(node)) return ['use of Function'];
  if (member === 'Function' && node.computed) return ['use of Function'];
  if (TELEMETRY.has(name ?? member ?? '')) return [`telemetry call ${name ?? member}`];
  if (scriptBlob(node)) return ['a script in a blob'];
  if (node.type === 'CallExpression' || node.type === 'NewExpression') {
    const callee = calledName(node.callee);
    const [first, second] = node.arguments as Node[];
    if (/^set(Timeout|Interval)$/.test(callee ?? '') && literalText(first) !== undefined) {
      return ['eval of a timer string'];
    }
    const attribute = callee === 'setAttribute' ? literalText(first) : undefined;
    if (attribute?.toLowerCase().startsWith('on') && second) {
      if (!inputProbe(node.arguments as Node[])) return ['inline handler'];
    }
    // The probe's body under a name that cannot be read is not the probe.
    if (callee === 'setAttribute' && attribute === undefined && literalText(second) === 'return;') {
      return ['inline handler'];
    }
  }
  const value =
    node.type === 'TemplateElement'
      ? (node.value as { cooked?: string }).cooked
      : node.type === 'Literal'
        ? node.value
        : undefined;
  if (typeof value !== 'string' || NAMES.has(value)) return [];
  if (executable(value)) return own.has(node) ? [] : [`executable address ${value}`];
  return external(value) ? [`external reference ${value}`] : [];
}

function dataProblems(value: unknown): string[] {
  if (typeof value === 'string') {
    if (executable(value)) return [`executable address ${value}`];
    return NAMES.has(value) || !external(value) ? [] : [`external reference ${value}`];
  }
  if (value === null || typeof value !== 'object') return [];
  return Object.values(value).flatMap(dataProblems);
}

async function fileProblems(path: string, body: Buffer): Promise<string[]> {
  if (path === NOTICES) return [];
  const magic = INERT[extname(path)]?.magic;
  if (magic) {
    return body.subarray(0, magic.length).equals(magic) ? [] : ['not the kind its name says'];
  }
  const text = body.toString();
  switch (extname(path)) {
    case '.html':
    case '.svg':
      return [
        ...(/<\?xml-stylesheet|<!ENTITY/i.test(text) ? ['stylesheet instruction or entity'] : []),
        ...markupProblems(text),
      ];
    case '.css':
      return styleProblems(text);
    case '.js': {
      const nodes = await syntaxNodes(path, text);
      const inert = new Set(nodes.flatMap(inertFunction));
      const own = new Set(nodes.flatMap(reactsOwn));
      return nodes.flatMap((node) => nodeProblems(node, inert, own));
    }
    case '.json':
      return dataProblems(JSON.parse(text));
    default:
      return ['a kind of file the content scan cannot read'];
  }
}

/** What an emitted file holds that the page must not ship. */
export async function contentProblems(path: string, body: Buffer | string): Promise<string[]> {
  const problems = await fileProblems(path, Buffer.from(body));
  return problems.map((problem) => `${path}: ${problem.slice(0, 160)}`);
}
