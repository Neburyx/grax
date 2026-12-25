/** A result as a CSV file that a spreadsheet program may open. */
import type { Cell } from '@grax/wire';
import type { Table } from './json.ts';
import { cellText } from './value.ts';

/** A text that begins so may be read as a formula; the last four are the full-width `=`, `+`, `-`, `@`. */
const FORMULA = /^[=+\-@\t\r\n\uFF1D\uFF0B\uFF0D\uFF20]/;
/** A `;` or a tab separates fields for some programs, as under some locales. */
const QUOTED = /[",;\t\r\n]/;

const quoted = (text: string) => `"${text.replaceAll('"', '""')}"`;
const field = (text: string) => (QUOTED.test(text) ? quoted(text) : text);

/** A text from the database, a column's name among them. An empty one is told from `null`. */
const textField = (text: string) =>
  text === '' ? '""' : field(FORMULA.test(text) ? `'${text}` : text);

/** Only a string takes the `'`: a number that begins with `-` is no formula. */
function cellField(cell: Cell): string {
  if (cell === null) return '';
  return typeof cell === 'string' ? textField(cell) : field(cellText(cell).text);
}

const record = (fields: string[]) => `${fields.join(',')}\r\n`;

/** UTF-8 with a byte-order mark: the names, then a record for each row. A part each, never joined. */
export function csvBlob({ columns, rows }: Table): Blob {
  const parts = ['\uFEFF', record(columns.map(textField))];
  for (const row of rows) parts.push(record(row.map(cellField)));
  return new Blob(parts, { type: 'text/csv;charset=utf-8' });
}
