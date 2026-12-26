import { describe, expect, it } from 'vitest';
import { bounded, unsaid } from '../src/format/text.ts';
import { drawn, HEIGHT, page } from '../src/format/window.ts';

describe('the lines of a list that are drawn', () => {
  it.each([
    ['at the top', 0, 10_002, [0, 22]],
    ['in the middle', 500 * HEIGHT, 10_002, [488, 522]],
    ['at the end', 10_002 * HEIGHT - 300, 10_002, [9980, 10_002]],
    ['of a short list', 0, 3, [0, 3]],
    ['of a list shorter than where it was scrolled to', 900 * HEIGHT, 3, [0, 3]],
    ['of none', 0, 0, [0, 0]],
  ])('are those in view and a few more, %s', (_, scrolled, count, lines) => {
    expect(drawn(scrolled, count)).toEqual(lines);
  });
});

describe('the bound on a drawn text', () => {
  it.each([
    ['one under it', 'abc', 4, 'abc', 0],
    ['at it', 'abcd', 4, 'abcd', 0],
    ['one over it', 'abcde', 4, 'abcd', 1],
    ['across a character of two units', 'abc\u{1f600}d', 4, 'abc', 3],
    ['just after one', 'ab\u{1f600}d', 4, 'ab\u{1f600}', 1],
  ])('cuts %s', (_, text, limit, shown, more) => {
    expect(bounded(text, limit)).toEqual({ shown, more });
  });
});

describe('what says that a text goes on', () => {
  it.each([
    [1, '… 1 more character'],
    [2, '… 2 more characters'],
    [1_234, '… 1,234 more characters'],
  ])('counts %i', (more, said) => {
    expect(unsaid(more)).toBe(said);
  });
});

describe('a page of columns', () => {
  it.each([
    ['all of a hundred', 0, 100, [0, 100]],
    ['the first of one more', 0, 101, [0, 100]],
    ['the last of one more', 100, 101, [100, 101]],
    ['one in the middle', 100, 250, [100, 200]],
    ['a short last one', 200, 250, [200, 250]],
  ])('is %s', (_, from, total, columns) => {
    expect(page(from, total)).toEqual(columns);
  });
});
