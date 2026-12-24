/** A text as it may be drawn: what cannot be seen, or reorders what is around it, as its escape. */
import { CONTROLS, tokens } from '@grax/language';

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
    // Neighbours are one piece: a text of controls alone is not an element for each.
    const last = found.at(-1);
    if (index === from && last?.escaped) last.text += `\\u${code}`;
    else found.push({ text: `\\u${code}`, escaped: true });
    from = index + 1;
  }
  if (from < text.length) found.push({ text: text.slice(from), escaped: false });
  return found;
}

/** The first `limit` UTF-16 units of a text, one less where that would halve a character. */
export function bounded(text: string, limit: number): { shown: string; more: number } {
  if (text.length <= limit) return { shown: text, more: 0 };
  const halved = (text.codePointAt(limit - 1) ?? 0) > 0xffff;
  const shown = text.slice(0, halved ? limit - 1 : limit);
  return { shown, more: text.length - shown.length };
}

/** What says that a text goes on. */
export function unsaid(more: number): string {
  return `… ${more.toLocaleString('en-US')} more ${more === 1 ? 'character' : 'characters'}`;
}

/** A string as JSON spells it; its last quote may have been cut off. */
const STRING = /"[^"\\]*(?:\\.[^"\\]*)*"?/g;

export interface Part {
  text: string;
  string: boolean;
}

function apart(line: string, strings: { from: number; to: number }[]): Part[] {
  const found: Part[] = [];
  let end = 0;
  for (const { from, to } of strings) {
    if (from > end) found.push({ text: line.slice(end, from), string: false });
    found.push({ text: line.slice(from, to), string: true });
    end = to;
  }
  if (end < line.length) found.push({ text: line.slice(end), string: false });
  return found;
}

/** A line of JSON as its strings, keys among them, and what stands between them. */
export const parts = (line: string) =>
  apart(
    line,
    Array.from(line.matchAll(STRING), ({ 0: text, index }) => ({
      from: index,
      to: index + text.length,
    })),
  );

/** A statement likewise, its strings as the editor colours them. */
export const statementParts = (statement: string) =>
  apart(
    statement,
    tokens(statement).filter(({ kind }) => kind === 'string'),
  );
