import { describe, expect, it } from 'vitest';
import { type Prefix, prefixed } from '../src/state/explain.ts';
import { profiles } from '../src/state/profile.ts';

const PREFIXES: Prefix[] = ['EXPLAIN', 'PROFILE'];

describe.each(PREFIXES)('a statement to be sent with %s', (prefix) => {
  const word = prefix.toLowerCase();
  const mixed = word.replace(/./g, (c, n) => (n % 2 ? c : c.toUpperCase()));

  it.each([
    'MATCH (n) RETURN n',
    ' \n RETURN 1\n',
    '',
    '(n)',
    `RETURN '${prefix}'`,
    `RETURN 'a\n${word} b'`,
  ])('gets the prefix, and is otherwise untouched: %j', (statement) => {
    expect(prefixed(statement, prefix)).toBe(`${prefix} ${statement}`);
  });

  it.each([
    `${prefix} RETURN 1`,
    `${word} RETURN 1`,
    `${mixed}\nRETURN 1`,
    ` \t\r\n${word} RETURN 1`,
    `\u00a0\u0085\u2028\u3000${word} RETURN 1`,
    `${word}(n)`,
    word,
  ])('is left as it is if that is its first word: %j', (statement) => {
    expect(prefixed(statement, prefix)).toBe(statement);
  });

  it.each([
    `${word}X RETURN 1`,
    `${word}_`,
    `${word}1`,
    `\u200b${word} 1`,
    `\ufeff${word} 1`,
    `// ${word}\n1`,
  ])('gets it where the word only looks to be first: %j', (statement) => {
    expect(prefixed(statement, prefix)).toBe(`${prefix} ${statement}`);
  });
});

it('leaves it to the server to refuse the two prefixes together', () => {
  expect(prefixed('PROFILE RETURN 1', 'EXPLAIN')).toBe('EXPLAIN PROFILE RETURN 1');
  expect(prefixed('explain RETURN 1', 'PROFILE')).toBe('PROFILE explain RETURN 1');
});

it('always makes a statement that runs out of PROFILE, and never out of EXPLAIN', () => {
  for (const statement of ['RETURN 1', 'PROFILE RETURN 1', ' profile RETURN 1', 'PROFILEX']) {
    expect(profiles(prefixed(statement, 'PROFILE'))).toBe(true);
    expect(profiles(prefixed(statement, 'EXPLAIN'))).toBe(false);
  }
});
