/** Result values spelled as the wire spells them, and a table of them as lines of JSON. */
import type { Cell } from '@grax/wire';

export interface Table {
  columns: string[];
  rows: Cell[][];
}

const list = (parts: string[]) => `[${parts.join(',')}]`;
const object = (entries: [string, string][]) =>
  `{${entries.map(([name, value]) => `${JSON.stringify(name)}:${value}`).join(',')}}`;
const tagged = (tag: string, payload: string) =>
  object([
    ['$grax', JSON.stringify(tag)],
    ['v', payload],
  ]);
const members = (values: Map<string, Cell>) =>
  object(Array.from(values, ([name, value]) => [name, cellJson(value)]));
const strings = (values: string[]) => list(values.map((value) => JSON.stringify(value)));

/** As deep as the value, which the decoder has bounded. No number passes through a `Number`. */
export function cellJson(cell: Cell): string {
  if (cell === null || typeof cell !== 'object') return JSON.stringify(cell);
  if (Array.isArray(cell)) return list(cell.map(cellJson));
  switch (cell.type) {
    case 'int':
      return typeof cell.value === 'bigint' ? tagged('int', `"${cell.value}"`) : `${cell.value}`;
    case 'float':
      return ['nan', 'inf', '-inf', '-0'].includes(cell.text)
        ? tagged('f64', `"${cell.text}"`)
        : cell.text;
    case 'bytes':
      return tagged(
        'bytes',
        `"${btoa(Array.from(cell.value, (b) => String.fromCharCode(b)).join(''))}"`,
      );
    case 'map': {
      const reserved = [...cell.entries.keys()].some((name) => name.startsWith('$grax'));
      return reserved ? tagged('map', members(cell.entries)) : members(cell.entries);
    }
    case 'node':
      return tagged(
        'node',
        object([
          ['db', JSON.stringify(cell.db)],
          ['id', JSON.stringify(cell.id)],
          ['labels', strings(cell.labels)],
          ['props', members(cell.props)],
        ]),
      );
    case 'edge':
      return tagged(
        'edge',
        object([
          ['db', JSON.stringify(cell.db)],
          ['id', JSON.stringify(cell.id)],
          ['type', JSON.stringify(cell.relationshipType)],
          ['src', JSON.stringify(cell.src)],
          ['dst', JSON.stringify(cell.dst)],
          ['props', members(cell.props)],
        ]),
      );
    case 'path':
      return tagged(
        'path',
        object([
          ['db', JSON.stringify(cell.db)],
          ['nodes', strings(cell.nodes)],
          ['edges', strings(cell.edges)],
        ]),
      );
    default:
      return cell satisfies never;
  }
}

/** The columns, each row, and the end. */
export const lineCount = ({ rows }: Table) => rows.length + 2;

/** Spelled when it is asked for: a table is never spelled whole. */
export function lineAt({ columns, rows }: Table, at: number): string {
  if (at === 0) return `{"columns":${strings(columns)},"rows":[`;
  const row = rows[at - 1];
  if (!row) return ']}';
  return `${list(row.map(cellJson))}${at < rows.length ? ',' : ''}`;
}
