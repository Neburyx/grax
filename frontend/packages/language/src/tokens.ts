/** The statement's words as the server's lexer takes them, for colour only. */
export type Kind = 'keyword' | 'string' | 'number' | 'parameter';

/** The length, in UTF-16 units, above which a statement is neither coloured nor completed. */
export const LIMIT = 100_000;

/** The lexer's reserved words; `true`, `false` and `null` among them. */
export const KEYWORDS = new Set(
  [
    'MATCH WHERE RETURN AS DISTINCT ORDER BY ASC DESC SKIP LIMIT WITH',
    'CREATE SET REMOVE DELETE DETACH INDEX ON DROP EXPLAIN PROFILE',
    'AND OR NOT IS IN STARTS ENDS CONTAINS TRUE FALSE NULL',
    'MERGE UNWIND CALL OPTIONAL',
  ]
    .join(' ')
    .split(' '),
);

/**
 * A quote, which begins a string; a parameter; a word; a number. What matches none of these is
 * plain. There are no comments. Without the `u` and `i` flags a word and a digit are ASCII, as to
 * the lexer.
 */
const TOKEN = /['"]|\$[A-Za-z_]\w*|[A-Za-z_]\w*|\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g;

/**
 * Where the string that begins with the quote at `from` ends: after the same quote, or with the text,
 * which it may run over lines to; one past the text where a backslash is the last of it, with nothing
 * after it. A loop: a pattern runs out of stack over a few million escapes.
 */
export function closing(text: string, from: number): number {
  const quote = text[from];
  let at = from + 1;
  for (; at < text.length; at++) {
    if (text[at] === quote) return at + 1;
    // What a backslash is before ends nothing.
    if (text[at] === '\\') at++;
  }
  return at;
}

function kindOf(word: string): Kind | undefined {
  if (word.startsWith('$')) return 'parameter';
  if (/^\d/.test(word)) return 'number';
  return KEYWORDS.has(word.toUpperCase()) ? 'keyword' : undefined;
}

/** What has a colour, in order, in UTF-16 units of the text. */
export function tokens(text: string): { from: number; to: number; kind: Kind }[] {
  const found: { from: number; to: number; kind: Kind }[] = [];
  TOKEN.lastIndex = 0;
  for (let match = TOKEN.exec(text); match; match = TOKEN.exec(text)) {
    const { 0: word, index: from } = match;
    const quoted = word === "'" || word === '"';
    const to = quoted ? Math.min(closing(text, from), text.length) : from + word.length;
    TOKEN.lastIndex = to;
    const kind = quoted ? 'string' : kindOf(word);
    if (kind) found.push({ from, to, kind });
  }
  return found;
}
