/** A text as it may be drawn: what cannot be seen, or reorders what is around it, as its escape. */
import { CONTROLS, closing, tokens } from '@grax/language';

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

/** What is drawn of a text: its beginning, and how much of it is left unsaid. */
export type Shown = ReturnType<typeof bounded>;

/**
 * The same, to be kept: its beginning is a string of its own, as a slice of the text would hold the
 * whole of it for as long as the beginning is held.
 */
export function kept(text: string, limit: number): Shown {
  const { shown, more } = bounded(text, limit);
  return { shown: more ? shown.split('').join('') : shown, more };
}

/** What says that a text goes on. */
export function unsaid(more: number): string {
  return `… ${more.toLocaleString('en-US')} more ${more === 1 ? 'character' : 'characters'}`;
}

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

/**
 * A line of JSON as its strings, keys among them, and what stands between them. A string's last
 * quote may have been cut off.
 */
export function parts(line: string): Part[] {
  const strings: { from: number; to: number }[] = [];
  for (let from = line.indexOf('"'); from >= 0; ) {
    const end = closing(line, from);
    // A backslash that a cut has left alone at the end is no part of the string.
    const to = end > line.length ? line.length - 1 : end;
    strings.push({ from, to });
    from = line.indexOf('"', to);
  }
  return apart(line, strings);
}

/** A statement likewise, its strings and comments as the editor sets them apart. */
export const statementParts = (statement: string) =>
  apart(
    statement,
    tokens(statement).filter(({ kind }) => kind === 'string' || kind === 'comment'),
  );

/** The details of a value show no more than this at once. */
export const PART = 100_000;

/** An escape in quoted text that may go on past where the text before it ends. */
const BEGUN = /\\(?:u[\da-f]{0,3})?$/;

/** `end`, or where the escape that it falls in begins. */
function whole(text: string, from: number, end: number): number {
  // No escape still unfinished is longer than five: `\u000`.
  const begun = BEGUN.exec(text.slice(Math.max(from, end - 5), end));
  if (!begun) return end;
  const at = end - begun[0].length;
  // An even run of them up to here is escaped backslashes, and begins nothing.
  let run = 0;
  while (at - run >= from && text[at - run] === '\\') run++;
  return run % 2 === 1 ? at : end;
}

/**
 * Where each part of a text begins, and its end. No part halves a character, nor, unless the text is
 * plain, an escape.
 */
export function cuts(text: string, size: number, plain: boolean): number[] {
  const at = [0];
  let from = 0;
  while (text.length - from > size) {
    const end = from + bounded(text.slice(from, from + size + 1), size).shown.length;
    from = plain ? end : whole(text, from, end);
    at.push(from);
  }
  at.push(text.length);
  return at;
}

/**
 * What of each part lies from `from` up to `to`. The strings are found in the whole text first, so
 * that one which a cut falls in is still known for a string on both sides of it.
 */
export function within(whole: Part[], from: number, to: number): Part[] {
  const found: Part[] = [];
  let at = 0;
  for (const { text, string } of whole) {
    const next = at + text.length;
    if (next > from && at < to) {
      found.push({ text: text.slice(Math.max(0, from - at), to - at), string });
    }
    at = next;
  }
  return found;
}
