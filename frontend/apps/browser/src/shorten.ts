/**
 * A long name cut in its middle, so that two that differ only at their end are still told apart:
 * `AAAA…AAAX`.
 */
import { pieces } from './format/text.ts';

/**
 * The name, or where it has more than `most` characters its start and its end with one `…` between,
 * `most` in all. A character is a code point, so no pair is split; no more of a long name is read
 * than is returned. What cannot be seen is left in it: for drawing as `DbText` does.
 */
export function middle(name: string, most: number): string {
  // No more units than that are no more characters; more than twice that are certainly more.
  if (name.length <= most || (name.length <= 2 * most && Array.from(name).length <= most)) {
    return name;
  }
  const tail = Math.floor((most - 1) / 2);
  const head = most - 1 - tail;
  // Twice as many units hold at least as many characters; a pair halved by a slice is left out.
  const start = Array.from(name.slice(0, 2 * head)).slice(0, head);
  const end = tail > 0 ? Array.from(name.slice(-2 * tail)).slice(-tail) : [];
  return `${start.join('')}…${end.join('')}`;
}

/** The same as a plain text, for a title or a name read aloud: what cannot be seen as its escape. */
export const shorten = (name: string, most: number): string =>
  pieces(middle(name, most))
    .map((piece) => piece.text)
    .join('');
