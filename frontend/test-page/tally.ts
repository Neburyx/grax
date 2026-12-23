/** Checks and counts the rows in place of drawing them: it keeps two numbers of each, no contents. */
import type { Sink } from '@grax/client';
import type { Cell } from '@grax/wire';
import { shown } from './show.ts';

const integer = (cell: Cell | undefined) =>
  cell && typeof cell === 'object' && !Array.isArray(cell) && cell.type === 'int'
    ? Number(cell.value)
    : Number.NaN;
/** The cells that follow the list, as the page writes them. */
const rest = (row: Cell[]) => row.slice(3).map(shown).join();

/**
 * Of rows that begin with their own number, a text, and the list of the numbers from that number
 * times its length on. The text's beginning, before its `x`s, the length of the list and the cells
 * after it are the same in every row. The first row that is not so is kept by what is wrong.
 */
export function tally() {
  const total = {
    columns: [] as string[],
    rows: 0,
    /** Of the header and then of each row. */
    bytes: [] as number[],
    /** Of each row's text; a total would hide one too long beside one too short. */
    lengths: [] as number[],
    first: [] as string[],
    fault: null as { kind: 'number' | 'text' | 'list' | 'cells'; row: number } | null,
  };
  let like = { head: '', items: 0, rest: '' };
  let last: Cell[] = [];
  const wrong = ([number, text, list, ...others]: Cell[]) => {
    if (integer(number) !== total.rows) return 'number';
    if (typeof text !== 'string' || !text.startsWith(like.head)) return 'text';
    if (/[^x]/.test(text.slice(like.head.length))) return 'text';
    const from = total.rows * like.items;
    if (!Array.isArray(list) || list.length !== like.items) return 'list';
    if (list.some((each, at) => integer(each) !== from + at)) return 'list';
    return others.map(shown).join() === like.rest ? undefined : 'cells';
  };
  const sink: Sink = {
    header: (columns, bytes) => {
      total.columns = columns;
      total.bytes.push(bytes);
    },
    rows: (rows, bytesPerRow) => {
      for (const [at, row] of rows.entries()) {
        const [, text, list] = row;
        if (total.rows === 0) {
          total.first = row.map(shown);
          const head = typeof text === 'string' ? text.replace(/x+$/, '') : '';
          like = { head, items: Array.isArray(list) ? list.length : 0, rest: rest(row) };
        }
        const kind = total.fault ? undefined : wrong(row);
        if (kind) total.fault = { kind, row: total.rows };
        total.rows += 1;
        total.bytes.push(bytesPerRow[at] ?? Number.NaN);
        total.lengths.push(typeof text === 'string' ? text.length : Number.NaN);
        last = row;
      }
    },
  };
  return { sink, result: () => ({ ...total, last: last.map(shown) }) };
}
