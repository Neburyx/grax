/** A value as a cell of the table spells it. */
import type { Cell } from '@grax/wire';
import { base64 } from './json.ts';
import { kept, type Shown } from './text.ts';

export interface CellText {
  text: string;
  /** It may hold strings in quotes, each of which is to be drawn apart. A plain string holds none. */
  quoted: boolean;
}

/**
 * A string that would be taken for something else if it were drawn as it is: nothing, or another
 * kind of value; one that begins as a quoted string or a value that holds others does, however far
 * off its end; one with white space at an end or a break inside; one in which an escape is typed, which
 * would be taken for a character that cannot be seen.
 */
const MISTAKEN =
  /^$|^(?:null|true|false|NaN|-?Infinity|-?\d[\d.eE+-]*)$|^\s|\s$|[\n\r\t]|^["[{(]|^(?:bytes|path) |\\u[\da-f]{4}/i;
/** A key, a label or a type that needs no quotes. */
const NAME = /^[A-Za-z_]\w*$/;

const FLOATS = new Map([
  ['nan', 'NaN'],
  ['inf', 'Infinity'],
  ['-inf', '-Infinity'],
  ['-0', '-0.0'],
]);

const name = (text: string) => (NAME.test(text) ? text : JSON.stringify(text));
const members = (values: Map<string, Cell>) =>
  `{${Array.from(values, ([key, value]) => `${name(key)}: ${inside(value)}`).join(', ')}}`;
/** The properties of a node or a relationship, after a space, if it has any. */
const props = (values: Map<string, Cell>) => (values.size > 0 ? ` ${members(values)}` : '');

/** A value among others: a string there is always quoted. */
function inside(cell: Cell): string {
  if (cell === null || typeof cell !== 'object') return JSON.stringify(cell);
  if (Array.isArray(cell)) return `[${cell.map(inside).join(', ')}]`;
  switch (cell.type) {
    // No number passes through a `Number`.
    case 'int':
      return `${cell.value}`;
    case 'float':
      return FLOATS.get(cell.text) ?? cell.text;
    case 'bytes':
      return `bytes ${base64(cell.value)}`;
    case 'map':
      return members(cell.entries);
    case 'node': {
      const labels = cell.labels.map((label) => `:${name(label)}`).join('');
      return `(${cell.id}${labels}${props(cell.props)})`;
    }
    case 'edge':
      return `[${cell.id}:${name(cell.relationshipType)} ${cell.src} → ${cell.dst}${props(cell.props)}]`;
    case 'path':
      return `path nodes ${cell.nodes.join(', ')}; relationships ${cell.edges.join(', ') || 'none'}`;
    default:
      return cell satisfies never;
  }
}

export function cellText(cell: Cell): CellText {
  if (typeof cell !== 'string') return { text: inside(cell), quoted: true };
  return MISTAKEN.test(cell)
    ? { text: JSON.stringify(cell), quoted: true }
    : { text: cell, quoted: false };
}

/** A cell of a table draws no more than this, and so does a column's name. */
export const CELL = 1_000;

interface CellShown extends Shown {
  quoted: boolean;
}

/** What is drawn of each cell of a row, by its column, kept for as long as the row is. */
const drawnCells = new WeakMap<Cell[], Map<number, CellShown>>();

/** A cell is spelled for this once, however the table is scrolled or the views are exchanged. */
export function cellShown(row: Cell[], column: number): CellShown {
  let cells = drawnCells.get(row);
  if (!cells) {
    cells = new Map();
    drawnCells.set(row, cells);
  }
  let found = cells.get(column);
  if (!found) {
    const { text, quoted } = cellText(row[column] ?? null);
    found = { ...kept(text, CELL), quoted };
    cells.set(column, found);
  }
  return found;
}
