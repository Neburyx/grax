import { describe, expect, it } from 'vitest';
import { pieces } from '../src/format/text.ts';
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
});
