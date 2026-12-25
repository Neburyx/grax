/** A result as a JSON file, its values spelled as the wire spells them. */
import { lineAt, lineCount, type Table } from './json.ts';

/** `{"columns":[…],"rows":[…]}`, a line for each row. A part each, never joined. */
export function jsonBlob(table: Table): Blob {
  const total = table.rows.length;
  const parts = Array.from(
    { length: lineCount(total, true) },
    (_, at) => `${lineAt(table, at, total)}\n`,
  );
  return new Blob(parts, { type: 'application/json' });
}
