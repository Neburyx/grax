import { describe, expect, it, vi } from 'vitest';
import { complete, type Names, writable } from '../src/complete.ts';
import { LIMIT, tokens } from '../src/tokens.ts';

// The tokenizer as it is, its calls counted.
vi.mock(import('../src/tokens.ts'), async (original) => {
  const real = await original();
  return { ...real, tokens: vi.fn(real.tokens) };
});

const NAMES: Names = {
  labels: ['Person'],
  relationshipTypes: ['KNOWS'],
  propertyKeys: ['name'],
};

/** The completion with the cursor where the `|` is. */
const ask = (marked: string, names = NAMES) =>
  complete(marked.replace('|', ''), marked.indexOf('|'), names);

describe('completion', () => {
  it.each([
    'MATCH (n:|',
    'MATCH (n:Pe|',
    'MATCH (n : |',
    'MATCH (n:\n|',
    'SET n:|',
    'REMOVE n:|',
    'WHERE n:|',
    'CREATE INDEX ON :|',
    'MATCH (a)-[r:KNOWS]->(b:|',
    'MATCH (n {name: 1}) WHERE n:|',
    'MATCH (n {x: size([1])}), (m:|',
    `WHERE n.x = '[{' AND n:|`,
    'MATCH (n) ) ] } SET n:|',
    'RETURN [(]) , n:|',
    'RETURN [x IN xs WHERE x:|',
    'RETURN [:|',
    `RETURN '-' [:|`,
  ])('offers labels in %j', (marked) => {
    expect(ask(marked)).toMatchObject({ kind: 'labels', options: ['Person'] });
  });

  it.each([
    'MATCH ()-[:|',
    'MATCH ()-[r:KN|',
    'MATCH (a {k: 1})-[:|',
    `()-[']', r:|`,
    'MATCH ()-[r}):|',
    'MATCH ()<- [ :|',
    'MATCH ()-[r:KNOWS|:|',
  ])('offers relationship types in %j', (marked) => {
    expect(ask(marked)).toMatchObject({ kind: 'relationshipTypes', options: ['KNOWS'] });
  });

  it.each([
    'RETURN n.|',
    'RETURN n.na|',
    'RETURN n . |',
    'RETURN x1.|',
    'RETURN $map.|',
    'RETURN (n).|',
    'RETURN xs[0].|',
    'RETURN true.|',
    'RETURN Null.|',
    'RETURN false .|',
    'RETURN $match.|',
    'MATCH (n {|',
    'MATCH (n {na|',
    'MATCH (n {a: 1, |',
    `CREATE (n {a: 'b:', |`,
    'CREATE (n {a: [1, 2], b: f(3, 4), |',
    'MATCH ()-[r {|',
  ])('offers property keys in %j', (marked) => {
    expect(ask(marked)).toMatchObject({ kind: 'propertyKeys', options: ['name'] });
  });

  it.each([
    // No position for a name.
    '|',
    'MATCH |',
    'MATCH (n|',
    'RETURN a, |',
    'RETURN [1, |',
    'MATCH (n {a: f(1, |',
    'MATCH (n {a: [1, |',
    'CREATE INDEX ON :Person(|',
    'RETURN .|',
    'RETURN + .|',
    'RETURN {a: 1}.|',
    'MATCH .|',
    'RETURN x IN.|',
    // A second type.
    'MATCH ()-[r:KNOWS:|',
    'MATCH ()-[r : KNOWS : KN|',
    'MATCH ()-[::|',
    'RETURN $|',
    // A value.
    'MATCH (n {name: |',
    'MATCH (n {name:Pe|',
    // A number or a range.
    'RETURN 1.|',
    'RETURN 1.5|',
    'RETURN 1.|5',
    'RETURN 2 . |',
    'MATCH ()-[*1..|',
    'MATCH ()-[*..|',
    'RETURN n:1|',
    // Inside a string, open or closed further on.
    `RETURN 'n.|`,
    `RETURN "(n:|`,
    `RETURN 'n.|' AS x`,
    `RETURN 'a\\'.|`,
    `RETURN 'a\\|`,
    `RETURN 'one\nn.|`,
    // A string is no mark.
    `WHERE n: 'x' |`,
  ])('offers nothing in %j', (marked) => {
    expect(ask(marked)).toBeNull();
  });

  it.each([
    [`RETURN 'a'.|`, 'propertyKeys'],
    [`WHERE n.x = 'a\\'' AND n:|`, 'labels'],
    [`WHERE n.x = "a" + '' AND n:|`, 'labels'],
  ])('reads on after the closed string in %j', (marked, kind) => {
    expect(ask(marked)?.kind).toBe(kind);
  });

  it.each([
    ['(n:|)', 3, 3],
    ['(n:Pe|)', 3, 5],
    ['(n:Pe|rson {', 3, 9],
    ['(n:|Person)', 3, 9],
    ['RETURN n.na|me, 1', 9, 13],
    [`'𝄞' + n.n|`, 9, 10],
  ])('replaces the whole word in %j', (marked, from, to) => {
    expect(ask(marked)).toMatchObject({ from, to });
  });

  it.each([
    ['MATCH ()-[:|]->()', 'relationshipTypes'],
    ['MATCH (n {|})', 'propertyKeys'],
    ['MATCH (n:|) RETURN n', 'labels'],
    ['MATCH (a)-[r:|]->(b {name: 1}) RETURN r', 'relationshipTypes'],
    ['RETURN n.|, m:L', 'propertyKeys'],
  ])('reads only what is before the cursor in %j', (marked, kind) => {
    expect(ask(marked)?.kind).toBe(kind);
  });

  const long = `L${'x'.repeat(10_000)}`;
  const written = ['B', '_a1', long, 'Orders', 'XOR'];
  const unwritable = [
    ...['', '1a', 'a b', 'a-b', 'é', 'a\n', 'a\u202e', '<img>', 'x`y'],
    ...['Order', 'INDEX', 'null', 'true'],
  ];
  const all = [...unwritable, ...written];

  it.each([
    ['(n:|', 'labels'],
    ['-[:|', 'relationshipTypes'],
    ['n.|', 'propertyKeys'],
  ] as const)('offers in %j only names that can be written, long ones whole', (marked, kind) => {
    expect(ask(marked, { ...NAMES, [kind]: all })?.options).toEqual(written);
    expect(ask(marked, { ...NAMES, [kind]: unwritable })).toBeNull();
    expect(ask(marked, { ...NAMES, [kind]: [] })).toBeNull();
  });

  it('says which names can be written', () => {
    expect(all.filter(writable)).toEqual(written);
    // A keyword in any case.
    expect(['return', 'Return', 'RETURN', 'Returns'].filter(writable)).toEqual(['Returns']);
  });

  /** A statement of `length` units that ends in `tail`. */
  const sized = (length: number, tail: string, unit = ' ') =>
    unit.repeat(length - tail.length) + tail;

  it('answers up to the limit and not one unit over it', () => {
    expect(LIMIT).toBe(100_000);
    expect(complete(sized(LIMIT, 'n:'), LIMIT, NAMES)?.kind).toBe('labels');
    expect(complete(sized(LIMIT + 1, 'n:'), LIMIT + 1, NAMES)).toBeNull();
    // The whole statement counts, wherever the cursor is.
    expect(complete(`(n:${' '.repeat(LIMIT)}`, 3, NAMES)).toBeNull();
  });

  it.each([
    ['(', ']', 'labels'],
    ['{', ')', undefined],
    ['-[', '}', 'relationshipTypes'],
  ])('passes over closers with no %j open, at the limit', (opener, closer, kind) => {
    const half = opener.repeat(LIMIT / 2 / opener.length);
    const text = `${half}${closer.repeat(LIMIT / 2 - 1)}:`;
    expect(text).toHaveLength(LIMIT);
    expect(complete(text, text.length, NAMES)?.kind).toBe(kind);
  });

  it('closes what a closer passes, at the limit', () => {
    // Each `)` closes the `{` left open inside its own `(`.
    const text = `-[${'({)'.repeat((LIMIT - 4) / 3)}:`.padStart(LIMIT, ' ');
    expect(text).toHaveLength(LIMIT);
    expect(complete(text, LIMIT, NAMES)?.kind).toBe('relationshipTypes');
  });

  it.each(['MATCH (n', 'RETURN a ', 'n:1', sized(LIMIT + 1, 'n:')])(
    'does not tokenize where nothing can be offered: case %#',
    (text) => {
      vi.mocked(tokens).mockClear();
      expect(complete(text, text.length, NAMES)).toBeNull();
      expect(tokens).not.toHaveBeenCalled();
    },
  );
});
