import { KEYWORDS, LIMIT, tokens } from './tokens.ts';

/** The names of the database's schema. */
export interface Names {
  labels: readonly string[];
  relationshipTypes: readonly string[];
  propertyKeys: readonly string[];
}

export interface Completion {
  /** The word at the cursor, which an accepted name replaces, in UTF-16 units of the text. */
  from: number;
  to: number;
  kind: keyof Names;
  /** Every name of the kind that can be written, in the schema's order, not filtered by the word. */
  options: string[];
}

/** What the language can write as a name, keywords aside: it has no quoting for any other. */
const NAME = /^[A-Za-z_]\w*$/;
/** Whether a statement can write this name as it stands: the pattern above, and no keyword. */
export const writable = (name: string): boolean =>
  NAME.test(name) && !KEYWORDS.has(name.toUpperCase());
const OPENERS: Record<string, string> = { ')': '(', ']': '[', '}': '{' };

/**
 * Where the innermost bracket left open is, or -1. A closer with nothing of its kind open is passed
 * over at once, and every other one closes what it passes, so the time is that of the length.
 */
function innermost(code: string): number {
  const open: number[] = [];
  const counts = new Map<string, number>();
  const add = (opener: string, by: number) => counts.set(opener, (counts.get(opener) ?? 0) + by);
  for (let at = 0; at < code.length; at++) {
    const character = code.charAt(at);
    const opener = OPENERS[character];
    if ('([{'.includes(character)) {
      open.push(at);
      add(character, 1);
    } else if (opener && counts.get(opener)) {
      let closed: string;
      do {
        closed = code.charAt(open.pop() ?? -1);
        add(closed, -1);
      } while (closed !== opener);
    }
  }
  return open.at(-1) ?? -1;
}

/** Where the word that ends at `end` begins: a loop, as a pattern anchored there takes its square. */
function wordStart(text: string, end: number): number {
  let at = end;
  while (/\w/.test(text.charAt(at - 1))) at--;
  return at;
}

/**
 * Which names belong at `at`, decided from what is before it, with no parser; `null` where none do.
 */
export function complete(text: string, at: number, names: Names): Completion | null {
  if (text.length > LIMIT) return null;
  const from = wordStart(text, at);
  if (/^\d/.test(text.slice(from, at))) return null;
  // Most places have no such mark before them, and are told apart without reading the whole.
  const last = text.slice(0, from).trimEnd().at(-1);
  const head = text.slice(0, at);
  // A comment may stand between the mark and the word.
  const commented = head.includes('//') || head.includes('/*');
  if (!last || (!'.:{,'.includes(last) && !commented)) return null;

  const found = tokens(head);
  // Nothing is offered in a comment: a `//` that reaches the cursor, or a `/*` not yet ended.
  const final = found.at(-1);
  if (final?.kind === 'comment' && final.to === at) {
    const comment = head.slice(final.from);
    if (comment.startsWith('//') || comment.length < 4 || !comment.endsWith('*/')) return null;
  }
  // The text before the cursor, with nothing in its strings or comments taken for a bracket or a
  // mark: a comment is white space. A string that reaches the cursor, open or closed, so leaves no
  // mark before it.
  let code = '';
  for (const { from, to, kind } of found) {
    if (kind !== 'string' && kind !== 'comment') continue;
    code += head.slice(code.length, from) + (kind === 'string' ? '"' : ' ').repeat(to - from);
  }
  code += head.slice(code.length);

  const before = code.slice(0, from).trimEnd();
  const mark = before.at(-1);
  // What is before the mark.
  const left = before.slice(0, -1).trimEnd();
  let kind: keyof Names | undefined;
  if (mark === '.') {
    // A value ends in a word, a bracket or a quote; a number and a keyword are no such word.
    const other = found.some(
      (token) =>
        token.to === left.length &&
        (token.kind === 'number' ||
          (token.kind === 'keyword' && !/^(true|false|null)$/i.test(left.slice(token.from)))),
    );
    if (/[\w)\]"]/.test(left.slice(-1)) && !other) kind = 'propertyKeys';
  } else if (mark === ':') {
    const open = innermost(before);
    const bracket = before.charAt(open);
    // A bracket is a relationship's after a dash; any other is a list's, where a label is tested.
    if (bracket === '[' && before.slice(0, open).trimEnd().endsWith('-')) {
      // A relationship has one type: none follows a second colon.
      const second = left.slice(0, wordStart(left, left.length)).trimEnd().endsWith(':');
      if (!second) kind = 'relationshipTypes';
    } else if (bracket !== '{') kind = 'labels';
  } else if ((mark === '{' || mark === ',') && before.charAt(innermost(before)) === '{') {
    kind = 'propertyKeys';
  }
  if (!kind) return null;
  let to = at;
  while (/\w/.test(text.charAt(to))) to++;
  const options = names[kind].filter(writable);
  return options.length > 0 ? { from, to, kind, options } : null;
}
