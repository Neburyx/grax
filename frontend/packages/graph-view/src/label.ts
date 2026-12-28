/** A node's name inside its circle: on up to three lines, each as wide as the circle is there. */
import { RADIUS } from './spread.ts';

/** Of the name at the first fit, in pixels, and between its lines. */
export const NAME_SIZE = 11;
export const LINE_HEIGHT = 12;
const LINES = 3;
/** Kept clear inside the edge, and above and below the middle of a line. */
const PAD = 1;
const HALF = 3;
/** A word that is broken leaves this many characters on each side, where it can. */
const STUB = 3;

/** How wide a line may be whose middle is this far from the circle's. */
const chord = (radius: number, down: number) =>
  2 * Math.sqrt(Math.max(0, (radius - PAD) ** 2 - (Math.abs(down) + HALF) ** 2));
/** A circle smaller than this has room for two lines alone. */
const THREE = 24;

/** How many of these characters fit into `room`, one at least. */
function fitting(glyphs: string[], room: number, width: (text: string) => number): number {
  let count = 1;
  while (count < glyphs.length && width(glyphs.slice(0, count + 1).join('')) <= room) count++;
  return count;
}

/**
 * The first line of `rest`, of at most `most` characters, and how many it takes of them: up to a
 * space, or after a sign that parts words, else inside the word, with a hyphen between letters.
 */
function broken(rest: string[], most: number): [line: string, taken: number] {
  const upTo = (at: number): [string, number] => [rest.slice(0, at).join('').trimEnd(), at];
  for (let at = most; at > 0; at--) if (rest[at] === ' ') return upTo(at);
  for (let at = most; at > most / 3; at--)
    if ('-_.@/'.includes(rest[at - 1] ?? '')) return upTo(at);
  let end = rest.indexOf(' ');
  if (end < 0) end = rest.length;
  let at = Math.max(1, Math.min(most, end - STUB));
  const letter = (glyph = '') => /\p{L}/u.test(glyph);
  if (at < STUB || !letter(rest[at - 1]) || !letter(rest[at])) return upTo(at);
  // Room for the hyphen.
  if (at === most) at--;
  return [`${rest.slice(0, at).join('')}-`, at];
}

/**
 * The lines of a name, `width` measuring at `NAME_SIZE`. It takes as few lines as hold it, and
 * what three do not hold is cut with `…`.
 */
export function inCircle(name: string, width: (text: string) => number, radius = RADIUS): string[] {
  let lines: string[] = [];
  const many_ = radius < THREE ? LINES - 1 : LINES;
  for (let many = 1; many <= many_; many++) {
    let rest = [...name.trim()];
    lines = [];
    for (let line = 0; line < many && rest.length > 0; line++) {
      const room = chord(radius, (line - (many - 1) / 2) * LINE_HEIGHT);
      const most = fitting(rest, room, width);
      if (most === rest.length) {
        lines.push(rest.join(''));
        rest = [];
      } else if (line === many_ - 1) {
        const cut = fitting(rest, room - width('…'), width);
        lines.push(`${rest.slice(0, cut).join('').trimEnd()}…`);
        rest = [];
      } else {
        const [text, taken] = broken(rest, most);
        lines.push(text);
        rest = rest.slice(taken);
        while (rest[0] === ' ') rest.shift();
      }
    }
    if (rest.length === 0 && !lines.at(-1)?.endsWith('…')) break;
  }
  return lines;
}
