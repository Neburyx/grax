import { describe, expect, it } from 'vitest';
import { createSplitter } from '../src/lines.ts';

const encode = (text: string) => new TextEncoder().encode(text);

/** The lines of these pieces, as text with their lengths, and how it went wrong if it did. */
function split(pieces: Uint8Array[], max = 100) {
  const splitter = createSplitter(() => max);
  const lines: [string, number, boolean][] = [];
  const take = ({ bytes, length, ended }: { bytes: Uint8Array; length: number; ended: boolean }) =>
    lines.push([Array.from(bytes).join(), length, ended]);
  try {
    for (const piece of pieces) for (const line of splitter.push(piece)) take(line);
    const last = splitter.end();
    if (last) take(last);
  } catch (error) {
    return { lines, refused: String(error) };
  }
  return { lines };
}

describe('the splitter', () => {
  // Characters of several bytes, escapes, `\r\n`, blank lines, NUL, and no newline at the end.
  const body = encode('é€😀 "\\n\\u00e9"\n\n\r\n\u0000 x\r\ny');
  const whole = split([body]);

  it('gives the same lines however the bytes are cut', () => {
    expect(whole.lines.map(([, length, ended]) => [length, ended])).toEqual([
      [21, true],
      [1, true],
      [2, true],
      [5, true],
      [1, false],
    ]);
    const none = new Uint8Array();
    for (let a = 0; a <= body.length; a++) {
      for (let b = a; b <= body.length; b++) {
        const cut = [body.subarray(0, a), none, body.subarray(a, b), body.subarray(b)];
        expect(split(cut)).toEqual(whole);
      }
    }
    expect(split(Array.from(body, (byte) => Uint8Array.of(byte)))).toEqual(whole);
  });

  it.each<[string, string[], number, boolean]>([
    ['a line at its bound', ['abc\n'], 4, true],
    ['a line beyond it', ['abcd\n'], 4, false],
    ['a line beyond it in pieces', ['ab', 'cd', '\n'], 4, false],
    ['a newline that is one too many', ['abcd', '\n'], 4, false],
    ['an unended line at the bound', ['ab', 'cd'], 4, true],
    ['an unended line beyond it', ['ab', 'cde'], 4, false],
    ['a second line beyond it', ['a\nabcd\n'], 4, false],
  ])('judges %s', (_, pieces, max, passes) => {
    const { lines, refused } = split(pieces.map(encode), max);
    expect(refused).toBe(passes ? undefined : 'WireError: wire: too-large');
    // What passes is given out whole.
    const given = lines.reduce((sum, [, length]) => sum + length, 0);
    if (passes) expect(given).toBe(pieces.join('').length);
  });

  it('takes nothing once nothing may follow, not even an empty line', () => {
    for (const rest of ['x', '\n']) {
      expect(split([encode(rest)], 0).refused).toBe('WireError: wire: trailing-record');
    }
    expect(split([new Uint8Array()], 0)).toEqual({ lines: [] });
  });

  it('holds no more than the bound, and lets a line go when it is out', () => {
    const splitter = createSplitter(() => 100);
    const room: number[] = [];
    const give = (length: number, end: string) => {
      for (const line of splitter.push(encode('x'.repeat(length) + end))) {
        room.push(line.bytes.buffer.byteLength);
      }
    };
    for (const end of ['', '', '\n']) give(30, end);
    for (const end of ['', '\n']) give(2, end);
    expect(room[0]).toBeLessThanOrEqual(100);
    expect(room[1]).toBeLessThan(10);
  });

  it('copies a line that comes byte by byte only a few times over', () => {
    const set = Uint8Array.prototype.set;
    let copied = 0;
    Uint8Array.prototype.set = function (source: Uint8Array, at?: number) {
      copied += source.length;
      set.call(this, source, at);
    };
    const length = 1 << 16;
    try {
      const splitter = createSplitter(() => length);
      for (let at = 1; at < length; at++) Array.from(splitter.push(Uint8Array.of(1)));
      expect(splitter.end()?.length).toBe(length - 1);
    } finally {
      Uint8Array.prototype.set = set;
    }
    // At least once, which shows that the copies are counted.
    expect(copied).toBeGreaterThanOrEqual(length - 1);
    expect(copied).toBeLessThan(4 * length);
  });
});
