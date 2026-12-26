import { describe, expect, it } from 'vitest';
import { cuts, parts, within } from '../src/format/text.ts';
import { moved } from '../src/format/window.ts';

describe('the parts of a long text', () => {
  it.each([
    ['nothing', '', [0, 0]],
    ['one under the size', 'abc', [0, 3]],
    ['at it', 'abcd', [0, 4]],
    ['one over it', 'abcde', [0, 4, 5]],
    ['three of it', 'abcdefghijkl', [0, 4, 8, 12]],
    ['a character of two units across a cut', 'abc\u{1f600}de', [0, 3, 7]],
    ['one just before a cut', 'ab\u{1f600}de', [0, 4, 6]],
  ])('of %s begin here', (_, text, at) => {
    expect(cuts(text, 4, true)).toEqual(at);
  });

  it('are the whole text, one after another', () => {
    const text = 'a\u{1f600}'.repeat(50);
    const at = cuts(text, 7, true);
    const whole = parts(text);
    const joined = at.slice(1).map((to, n) =>
      within(whole, at[n] ?? 0, to)
        .map((part) => part.text)
        .join(''),
    );
    expect(joined.join('')).toBe(text);
    expect(joined.every((part) => part.length <= 7 && !/\p{Surrogate}/u.test(part))).toBe(true);
  });

  it('keep a string that a cut falls in a string on both sides', () => {
    const whole = parts('["abcdef", 1]');
    expect(within(whole, 0, 5)).toEqual([
      { text: '[', string: false },
      { text: '"abc', string: true },
    ]);
    expect(within(whole, 5, 13)).toEqual([
      { text: 'def"', string: true },
      { text: ', 1]', string: false },
    ]);
  });
});

describe('the strings of a line of JSON', () => {
  it.each([
    ['["a\\"b", "c\\\\"]', ['"a\\"b"', '"c\\\\"']],
    ['["never closed, 1]', ['"never closed, 1]']],
    ['"cut inside an escape\\', ['"cut inside an escape']],
  ])('of %j are these', (line, strings) => {
    expect(parts(line).flatMap(({ text, string }) => (string ? [text] : []))).toEqual(strings);
  });

  it('are found through five million escapes', () => {
    const text = `"${'\\n'.repeat(5_000_000)}"`;
    expect(parts(text)).toEqual([{ text, string: true }]);
  });
});

describe('a cut in quoted text', () => {
  it.each([
    ['falls in a line break', 'abcde\\nfg', [0, 5, 9]],
    ['follows one', 'abcd\\nefg', [0, 6, 9]],
    ['falls between two backslashes that are one', 'abcde\\\\fg', [0, 5, 9]],
    ['follows two', 'abcd\\\\efg', [0, 6, 9]],
    ['falls after three', 'abc\\\\\\nfg', [0, 5, 9]],
    ['falls just after the backslash of a long one', 'abcde\\u0007f', [0, 5, 11, 12]],
    ['falls before its last figure', 'a\\u0007bc', [0, 1, 7, 9]],
    ['follows a whole long one', '\\u0007abc', [0, 6, 9]],
  ])('%s', (_, text, at) => {
    expect(cuts(text, 6, false)).toEqual(at);
  });

  it('is left where it falls in a plain text', () => {
    expect(cuts('abcde\\nfg', 6, true)).toEqual([0, 6, 9]);
  });
});

describe('where a key takes the grid', () => {
  const within300 = { rows: 50, start: 100, end: 200 };
  const from = { row: 20, column: 150 };
  it.each([
    ['ArrowUp', false, 19, 150],
    ['ArrowDown', false, 21, 150],
    ['ArrowLeft', false, 20, 149],
    ['ArrowRight', false, 20, 151],
    ['PageUp', false, 11, 150],
    ['PageDown', false, 29, 150],
    ['Home', false, 20, 100],
    ['End', false, 20, 199],
    ['Home', true, 0, 150],
    ['End', true, 49, 150],
  ])('%s, far %s', (key, far, row, column) => {
    expect(moved(key, far, from, within300)).toEqual({ row, column });
  });

  it.each([
    ['ArrowUp', { row: 0, column: 100 }],
    ['ArrowLeft', { row: 0, column: 100 }],
    ['ArrowDown', { row: 49, column: 199 }],
    ['ArrowRight', { row: 49, column: 199 }],
    ['PageUp', { row: 3, column: 150 }],
    ['PageDown', { row: 45, column: 150 }],
  ])('%s stops at an edge', (key, at) => {
    const to = moved(key, false, at, within300);
    expect(to?.row).toBe(key === 'PageUp' ? 0 : key === 'PageDown' ? 49 : at.row);
    expect(to?.column).toBe(at.column);
  });

  it.each([
    ['a', false],
    ['Tab', false],
    ['ArrowDown', true],
  ])('leaves %s, far %s, alone', (key, far) => {
    expect(moved(key, far, from, within300)).toBeUndefined();
  });
});
