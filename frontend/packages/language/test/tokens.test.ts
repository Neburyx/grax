import { describe, expect, it } from 'vitest';
import { CONTROLS } from '../src/highlight.ts';
import { KEYWORDS, tokens } from '../src/tokens.ts';

/** Each coloured piece as its kind and its text. */
const read = (text: string) =>
  tokens(text).map(({ from, to, kind }) => `${kind} ${text.slice(from, to)}`);

describe('the tokens', () => {
  it('knows the 34 keywords and the three literal words, in any case', () => {
    expect(KEYWORDS.size).toBe(37);
    for (const word of KEYWORDS) {
      const first = word[0] + word.slice(1).toLowerCase();
      for (const spelled of [word, word.toLowerCase(), first]) {
        expect(read(spelled)).toEqual([`keyword ${spelled}`]);
      }
    }
  });

  it.each([
    ['matches _match match_ x1 XOR CASE', []],
    ['ſET ınDEX', []],
    ['n.order :Index', ['keyword order', 'keyword Index']],
    ['1..5', ['number 1', 'number 5']],
    ['.5 -1', ['number 5', 'number 1']],
    ['0x1F', ['number 0']],
    ['1e 1e+', ['number 1', 'number 1']],
    ['1.5E-3 2.', ['number 1.5E-3', 'number 2']],
    ['abc12 12abc', ['number 12']],
    [`'a\\'b' "a'b" '\\\\' x`, [`string 'a\\'b'`, `string "a'b"`, `string '\\\\'`]],
    [`'ab\\`, [`string 'ab\\`]],
    [`'one\nMATCH\n3' AS`, [`string 'one\nMATCH\n3'`, 'keyword AS']],
    [`"never closed\nRETURN 1`, [`string "never closed\nRETURN 1`]],
    ['$a_1 $ $1 $$a', ['parameter $a_1', 'number 1', 'parameter $a']],
    ['// RETURN 1', ['keyword RETURN', 'number 1']],
    [`/* 'x' */`, [`string 'x'`]],
  ])('reads %j', (text, found) => {
    expect(read(text)).toEqual(found);
  });

  // A repeated group of a pattern runs out of stack long before this.
  it.each(["'", '"'])('reads a string of five million escapes that begins with %s', (quote) => {
    const text = `${quote}${'\\n'.repeat(5_000_000)}${quote}`;
    expect(tokens(text)).toEqual([{ from: 0, to: text.length, kind: 'string' }]);
  });

  it('reads a long string that never closes, escapes and all', () => {
    const text = `'${'\\a'.repeat(50_000)}`;
    expect(tokens(text)).toEqual([{ from: 0, to: text.length, kind: 'string' }]);
  });
});

describe('the control characters', () => {
  const marked = (code: number) => new RegExp(CONTROLS.source).test(String.fromCharCode(code));
  const range = (from: number, to: number) => [...Array(to - from + 1).keys()].map((n) => from + n);

  it.each([0x202a, 0x202b, 0x202c, 0x2068])('marks %i, which the library would not', (code) => {
    expect(marked(code)).toBe(true);
  });

  it('marks the controls and the other characters of the list', () => {
    const all = [...range(0, 8), ...range(0x0a, 0x1f), ...range(0x7f, 0x9f), 0x061c, 0x200b];
    all.push(0x200e, 0x200f, 0x2028, 0x2029, 0x202d, 0x202e, 0x2066, 0x2067, 0x2069, 0xfeff);
    all.push(0xad, ...range(0xfff0, 0xfffc), ...range(0x2060, 0x206f));
    all.push(0x115f, 0x1160, 0x17b4, 0x17b5, 0x180e, 0x3164, 0xffa0);
    expect(all.filter((code) => !marked(code))).toEqual([]);
  });

  it('leaves letters, tab, the no-break space and what text and emoji are written with', () => {
    const left = [0x09, 0x20, 0x41, 0xa0, 0xe9, 0x05d0, 0x200c, 0x200d, 0x034f, 0x180b, 0xfe0f];
    expect(left.filter(marked)).toEqual([]);
  });
});
