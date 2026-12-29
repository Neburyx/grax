/** The statement's words as the server's lexer takes them, for colour only. */
export type Kind = 'keyword' | 'string' | 'number' | 'parameter' | 'comment';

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
 * A comment's opening; a quote, which begins a string; a parameter; a word; a number. What matches
 * none of these is plain. Without the `u` and `i` flags a word and a digit are ASCII, as to
 * the lexer.
 */
const TOKEN = /\/[/*]|['"]|\$[A-Za-z_]\w*|[A-Za-z_]\w*|\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g;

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

/** What is left of a `//` comment: it ends before a CR or LF. */
const LINE = /[^\r\n]*/y;

/**
 * Where the comment that opens at `from` ends: a `/*` past the first `*\/`, comments not nested,
 * and at the end of the text where there is none.
 */
function commentEnd(text: string, from: number): number {
  if (text[from + 1] === '*') {
    const at = text.indexOf('*/', from + 2);
    return at < 0 ? text.length : at + 2;
  }
  LINE.lastIndex = from;
  LINE.test(text);
  return LINE.lastIndex;
}

const SPACE = /\p{White_Space}*/uy;

/** Where a statement's first token begins: past white space and comments, as the lexer passes them. */
export function blankEnd(text: string): number {
  let at = 0;
  for (;;) {
    SPACE.lastIndex = at;
    SPACE.test(text);
    at = SPACE.lastIndex;
    if (!text.startsWith('//', at) && !text.startsWith('/*', at)) return at;
    at = commentEnd(text, at);
  }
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
    const comment = word === '//' || word === '/*';
    let to = from + word.length;
    if (quoted) to = Math.min(closing(text, from), text.length);
    else if (comment) to = commentEnd(text, from);
    TOKEN.lastIndex = to;
    let kind: Kind | undefined;
    if (quoted) kind = 'string';
    else kind = comment ? 'comment' : kindOf(word);
    if (kind) found.push({ from, to, kind });
  }
  return found;
}
