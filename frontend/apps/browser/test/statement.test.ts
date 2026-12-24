import { describe, expect, it } from 'vitest';
import { parts, pieces, statementParts } from '../src/format/text.ts';
import { profiles } from '../src/state/profile.ts';

describe('a statement', () => {
  it.each([
    'PROFILE MATCH (n) RETURN n',
    'profile RETURN 1',
    'PrOfIlE\nRETURN 1',
    ' \t\r\nPROFILE RETURN 1',
    '\u00a0\u0085\u2028\u3000profile RETURN 1',
    'profile(n)',
    'PROFILE',
  ])('runs by PROFILE: %j', (statement) => {
    expect(profiles(statement)).toBe(true);
  });

  it.each([
    'PROFILEX RETURN 1',
    'profile_ RETURN 1',
    'profile1',
    'EXPLAIN PROFILE',
    "RETURN 'PROFILE'",
    '// PROFILE RETURN 1',
    '\u200bPROFILE RETURN 1',
    '',
  ])('does not: %j', (statement) => {
    expect(profiles(statement)).toBe(false);
  });

  it('is drawn with what cannot be seen as its escape, and line breaks as they are', () => {
    expect(pieces('a\u202eb\nc\u0000')).toEqual([
      { text: 'a', escaped: false },
      { text: '\\u202E', escaped: true },
      { text: 'b\nc', escaped: false },
      { text: '\\u0000', escaped: true },
    ]);
    expect(pieces('<b>\ttab</b>')).toEqual([{ text: '<b>\ttab</b>', escaped: false }]);
    expect(pieces('')).toEqual([]);
  });

  it('has neighbouring escapes as one piece, but not across a line break', () => {
    expect(pieces('\u0000\u0001\u202e\n\u0002a')).toEqual([
      { text: '\\u0000\\u0001\\u202E', escaped: true },
      { text: '\n', escaped: false },
      { text: '\\u0002', escaped: true },
      { text: 'a', escaped: false },
    ]);
  });
});

describe('a line of JSON', () => {
  it.each<[string, string, string[]]>([
    ['keys and values', '{"a":"b","c":1}', ['"a"', '"b"', '"c"']],
    ['an escaped quote', '["a\\"b",1,"c"]', ['"a\\"b"', '"c"']],
    ['an escaped backslash before the closing quote', '["a\\\\",1,"c"]', ['"a\\\\"', '"c"']],
    ['a string cut off', '[1,"abc', ['"abc']],
    ['one cut after a backslash', '["ab\\', ['"ab']],
    ['one cut just after it opens', '[1,"', ['"']],
    ['one with a line separator left as it is', '["a\u2028b"]', ['"a\u2028b"']],
    ['none', '[1,2]', []],
  ])('has its strings apart, with %s', (_, line, strings) => {
    const found = parts(line);
    expect(found.filter((part) => part.string).map((part) => part.text)).toEqual(strings);
    expect(found.map((part) => part.text).join('')).toBe(line);
  });
});

describe('a statement as it is drawn', () => {
  it.each<[string, string, string[]]>([
    ['either quote, one inside the other', `RETURN 'a"b', 1, "c'd"`, [`'a"b'`, `"c'd"`]],
    ['an escaped quote', `RETURN 'a\\'b', 1`, [`'a\\'b'`]],
    ['a string cut off', `RETURN 1, 'abc`, [`'abc`]],
    ['one cut after a backslash', `RETURN 'ab\\`, [`'ab\\`]],
    ['none, its numbers and words as they are', 'MATCH (n) RETURN n, 1, $p', []],
  ])('has its strings apart, with %s', (_, statement, strings) => {
    const found = statementParts(statement);
    expect(found.filter((part) => part.string).map((part) => part.text)).toEqual(strings);
    expect(found.map((part) => part.text).join('')).toBe(statement);
  });
});
