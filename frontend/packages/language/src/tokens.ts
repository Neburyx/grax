/** The statement's words as the server's lexer takes them, for colour only. */
export type Kind = 'keyword' | 'string' | 'number' | 'parameter';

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
 * A string, which may run over lines and to the end of the text; a parameter; a word; a number.
 * What matches none of these is plain. There are no comments. Without the `u` and `i` flags a word
 * and a digit are ASCII, as to the lexer.
 */
const TOKEN =
  /'[^'\\]*(?:\\[\s\S][^'\\]*)*(?:'|\\?$)|"[^"\\]*(?:\\[\s\S][^"\\]*)*(?:"|\\?$)|\$[A-Za-z_]\w*|[A-Za-z_]\w*|\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g;

function kindOf(word: string): Kind | undefined {
  if (word.startsWith("'") || word.startsWith('"')) return 'string';
  if (word.startsWith('$')) return 'parameter';
  if (/^\d/.test(word)) return 'number';
  return KEYWORDS.has(word.toUpperCase()) ? 'keyword' : undefined;
}

/** What has a colour, in order, in UTF-16 units of the text. */
export function tokens(text: string): { from: number; to: number; kind: Kind }[] {
  return [...text.matchAll(TOKEN)].flatMap(({ 0: word, index }) => {
    const kind = kindOf(word);
    return kind ? [{ from: index, to: index + word.length, kind }] : [];
  });
}
