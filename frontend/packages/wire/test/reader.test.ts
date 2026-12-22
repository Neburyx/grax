import { describe, expect, it } from 'vitest';
import { type Node, readDocument, stringOf } from '../src/reader.ts';

const kind = (text: string) => {
  try {
    return readDocument(text).kind;
  } catch (error) {
    return (error as { kind?: string }).kind;
  }
};

describe('reader', () => {
  it.each([
    ...['', ' ', '[', ']', '{', '[1', '[1,]', '[1 2]', '1 2', '[]]', '{"a"}', '{"a":}', '{"a":1,}'],
    ...['{a:1}', '{1:1}', "'a'", 'True', 'nul', 'nullx', 'NaN', 'Infinity', '+1', '01', '-', '1.'],
    ...['.5', '1e', '1e+', '0x1', '\ufeff1', '1\u00a0', '\f1', '"', '"a', '"\\', '"\\x"'],
    ...['"\\u12"', '"\\u12g4"', '"\t"', '"\u0000"', '"\u001f"'],
    // A surrogate without its pair, escaped, raw or mixed.
    ...['"\\ud800"', '"\\udc00"', '"\\ud800x"', '"\\ud800\\ud800"', '"\ud800"', '"\udc00"'],
    ...['"\ud800x"', '"\ud800\\udc00"', '"\\ud800\udc00"', '{"\ud800":1}'],
  ])('refuses %j', (text) => {
    expect(kind(text)).toBe('syntax');
  });

  it.each([
    ['null', 'null'],
    [' \t\r\n true \n', 'true'],
    ['false', 'false'],
    ['-0', 'number'],
    ['-12.5e-07', 'number'],
    ['1E+400', 'number'],
    ['"\\"\\\\\\/\\b\\f\\n\\r\\t\\u0041"', 'string'],
    ['"\u007f\u2028\ud83d\ude00\\ud83d\\ude00"', 'string'],
    ['[ [ ] , { } ]', 'array'],
    ['{ "a" : [1] , "a" : {"b":2} }', 'object'],
  ])('reads %j', (text, expected) => {
    expect(kind(text)).toBe(expected);
  });

  it('keeps spans, spellings, order and duplicates', () => {
    const text = ' {"b":1.50, "\\u0062":[true]} ';
    const root = readDocument(text) as Extract<Node, { kind: 'object' }>;
    const span = ({ start, end }: Node) => text.slice(start, end);
    expect(span(root)).toBe(text.trim());
    expect(root.members.map(([key, value]) => [stringOf(text, key), span(value)])).toEqual([
      ['b', '1.50'],
      ['b', '[true]'],
    ]);
  });

  it('reads any depth without recursion', () => {
    const deep = 100_000;
    expect(kind('['.repeat(deep) + ']'.repeat(deep))).toBe('array');
    expect(kind(`${'{"a":'.repeat(deep)}1${'}'.repeat(deep)}`)).toBe('object');
    expect(kind('['.repeat(deep))).toBe('syntax');
  });
});
