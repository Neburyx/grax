import type { Cell } from '@grax/wire';
import { expect, it } from 'vitest';
import { tally } from '../tally.ts';

const int = (value: number): Cell => ({ type: 'int', value });
/** The row of a number, two items to its list. */
const row = (at: number, text = 'é😀 xx', list = [int(2 * at), int(2 * at + 1)]): Cell[] => [
  int(at),
  text,
  list,
  true,
];
const taken = (rows: Cell[][]) => {
  const { sink, result } = tally();
  sink.header(['a', 'b', 'c', 'd'], 10);
  sink.rows(rows.slice(0, 1), [100]);
  sink.rows(
    rows.slice(1),
    rows.slice(1).map(() => 20),
  );
  return result();
};

it('counts rows, keeps each size and length, the names and the first and last row', () => {
  expect(taken([row(0), row(1, 'é😀 x'), row(2, 'é😀 ')])).toEqual({
    columns: ['a', 'b', 'c', 'd'],
    rows: 3,
    bytes: [10, 100, 20, 20],
    lengths: [6, 5, 4],
    first: ['0', '"é😀 xx"', '[0,1]', 'true'],
    last: ['2', '"é😀 "', '[4,5]', 'true'],
    fault: null,
  });
});

it('tells apart two texts of which one is as much longer as the other is shorter', () => {
  const lengths = (...texts: string[]) => taken(texts.map((text, at) => row(at, text))).lengths;
  expect(lengths('é😀 x', 'é😀 ', 'é😀 xx')).toEqual([5, 4, 6]);
  expect(lengths('é😀 x', 'é😀 x', 'é😀 x')).toEqual([5, 5, 5]);
});

const good = [row(0), row(1), row(2), row(3)];
const second = (put: Cell[]) => [good[0] as Cell[], put, ...good.slice(2)];
it.each<[string, Cell[][], string, number]>([
  ['rows come twice in place of others', [row(0), row(0), row(3), row(3)], 'number', 1],
  ['the number is no integer', second(['1', ...row(1).slice(1)]), 'number', 1],
  ['the text is another', second(row(1, 'é😀 xyx')), 'text', 1],
  ['the text does not begin as the others', second(row(1, 'xx')), 'text', 1],
  ['the text is none', second([int(1), null, ...row(1).slice(2)]), 'text', 1],
  ['the list has another number', second(row(1, undefined, [int(2), int(4)])), 'list', 1],
  ['the list is short', second(row(1, undefined, [int(2)])), 'list', 1],
  ['the list is none', second([int(1), 'é😀 ', null, true]), 'list', 1],
  ['a cell after the list is another', second([...row(1).slice(0, 3), false]), 'cells', 1],
  ['a cell is missing', second(row(1).slice(0, 3)), 'cells', 1],
])('tells the first fault when %s', (_, rows, kind, at) => {
  expect(taken(rows).fault).toEqual({ kind, row: at });
});
