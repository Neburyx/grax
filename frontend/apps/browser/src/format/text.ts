/** A text as it may be drawn: what cannot be seen, or reorders what is around it, as its escape. */
import { CONTROLS } from '@grax/language';

export interface Piece {
  text: string;
  escaped: boolean;
}

export function pieces(text: string): Piece[] {
  const found: Piece[] = [];
  let from = 0;
  for (const { 0: character, index } of text.matchAll(CONTROLS)) {
    // A line break is shown as one.
    if (character === '\n') continue;
    if (index > from) found.push({ text: text.slice(from, index), escaped: false });
    const code = character.charCodeAt(0).toString(16).toUpperCase().padStart(4, '0');
    found.push({ text: `\\u${code}`, escaped: true });
    from = index + 1;
  }
  if (from < text.length) found.push({ text: text.slice(from), escaped: false });
  return found;
}
