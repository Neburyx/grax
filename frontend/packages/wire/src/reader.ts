import { WireError } from './error.ts';

/**
 * One JSON value as a span of the text. Nothing is evaluated: a number stays its spelling, and
 * members keep their order and their duplicates.
 */
export type Node = { start: number; end: number } & (
  | { kind: 'null' | 'true' | 'false' | 'number' | 'string' }
  | { kind: 'array'; items: Node[] }
  | { kind: 'object'; members: [Node, Node][] }
);

type Container = Extract<Node, { kind: 'array' | 'object' }>;

const NUMBER = /-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?/y;
const HEX = /^[0-9a-fA-F]{4}$/;
const LITERALS = ['null', 'true', 'false'] as const;

const refuse = () => new WireError('syntax');
const isHigh = (unit: number) => unit >= 0xd800 && unit <= 0xdbff;
const isLow = (unit: number) => unit >= 0xdc00 && unit <= 0xdfff;

/** JSON has four whitespace characters. */
export const isSpace = (char: string | undefined) =>
  char === ' ' || char === '\t' || char === '\n' || char === '\r';

/** The code unit of a `\uXXXX` escape whose backslash is at `at`. */
function escapedUnit(text: string, at: number): number {
  const digits = text.slice(at + 2, at + 6);
  if (text[at] !== '\\' || text[at + 1] !== 'u' || !HEX.test(digits)) throw refuse();
  return Number.parseInt(digits, 16);
}

/** The end of the string that opens at `start`; a surrogate, raw or escaped, must have its pair. */
function stringEnd(text: string, start: number): number {
  for (let at = start + 1; at < text.length; at++) {
    const unit = text.charCodeAt(at);
    if (unit === 0x22) return at + 1;
    if (unit < 0x20 || isLow(unit)) throw refuse();
    if (isHigh(unit)) {
      if (!isLow(text.charCodeAt(++at))) throw refuse();
    } else if (unit === 0x5c) {
      const next = text[at + 1];
      if (next !== 'u') {
        if (next === undefined || !'"\\/bfnrt'.includes(next)) throw refuse();
        at += 1;
        continue;
      }
      const escaped = escapedUnit(text, at);
      at += 5;
      if (isLow(escaped)) throw refuse();
      if (isHigh(escaped)) {
        if (!isLow(escapedUnit(text, at + 1))) throw refuse();
        at += 6;
      }
    }
  }
  throw refuse();
}

/** Reads one whole document. It loops over a stack of its own, so depth costs no recursion. */
export function readDocument(text: string): Node {
  let at = 0;
  const skip = () => {
    while (isSpace(text[at])) at++;
  };
  const take = (char: string) => {
    skip();
    const found = text[at] === char;
    if (found) at++;
    return found;
  };
  const string = (): Node => {
    skip();
    const start = at;
    if (text[start] !== '"') throw refuse();
    at = stringEnd(text, start);
    return { kind: 'string', start, end: at };
  };
  const scalar = (): Node => {
    const start = at;
    if (text[start] === '"') return string();
    const literal = LITERALS.find((word) => text.startsWith(word, start));
    if (literal) {
      at = start + literal.length;
      return { kind: literal, start, end: at };
    }
    NUMBER.lastIndex = start;
    if (!NUMBER.test(text)) throw refuse();
    at = NUMBER.lastIndex;
    return { kind: 'number', start, end: at };
  };

  const open: { node: Container; key?: Node }[] = [];
  for (;;) {
    // One value: a container is entered, anything else is complete at once.
    skip();
    const start = at;
    let done: Node;
    if (take('[')) {
      const node: Container = { kind: 'array', start, end: 0, items: [] };
      if (!take(']')) {
        open.push({ node });
        continue;
      }
      done = { ...node, end: at };
    } else if (take('{')) {
      const node: Container = { kind: 'object', start, end: 0, members: [] };
      if (!take('}')) {
        const key = string();
        if (!take(':')) throw refuse();
        open.push({ node, key });
        continue;
      }
      done = { ...node, end: at };
    } else {
      done = scalar();
    }
    // Hand it to the containers it closes, up to the one that goes on.
    for (;;) {
      const parent = open.at(-1);
      if (!parent) {
        skip();
        if (at !== text.length) throw refuse();
        return done;
      }
      const { node } = parent;
      if (node.kind === 'array') node.items.push(done);
      else node.members.push([parent.key as Node, done]);
      if (take(',')) {
        if (node.kind === 'object') {
          parent.key = string();
          if (!take(':')) throw refuse();
        }
        break;
      }
      if (!take(node.kind === 'array' ? ']' : '}')) throw refuse();
      node.end = at;
      open.pop();
      done = node;
    }
  }
}

/** The value of a string node. The reader has checked the token, so parsing it cannot fail. */
export function stringOf(text: string, { start, end }: Node): string {
  const inner = text.slice(start + 1, end - 1);
  return inner.includes('\\') ? (JSON.parse(text.slice(start, end)) as string) : inner;
}
