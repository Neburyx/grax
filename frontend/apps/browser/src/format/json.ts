/** Result values spelled as the wire spells them; a table of them, and a plan, as lines of JSON. */
import type { Cell, Plan, PlanNode } from '@grax/wire';
import { kept, type Shown } from './text.ts';

/** Lines of JSON, each spelled when it is asked for or before. */
export interface Lines {
  count: number;
  /** The whole line. */
  spell: (at: number) => string;
  /** What is drawn of it. */
  draw: (at: number) => Shown;
}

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
export const base64 = (bytes: Uint8Array) =>
  btoa(Array.from(bytes, (b) => String.fromCharCode(b)).join(''));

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
      return tagged('bytes', `"${base64(cell.value)}"`);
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

/** The columns, each row, and the end once there is one. */
export const lineCount = (rows: number, ended: boolean) => rows + (ended ? 2 : 1);

/**
 * Spelled when it is asked for: a table is never spelled whole. `total` is the rows there will be,
 * which a running result does not know.
 */
export function lineAt({ columns, rows }: Table, at: number, total: number): string {
  if (at === 0) return `{"columns":${strings(columns)},"rows":[`;
  const row = rows[at - 1];
  if (!row) return ']}';
  return `${rowJson(row)}${at < total ? ',' : ''}`;
}

const rowJson = (row: Cell[]) => list(row.map(cellJson));

/** A line of a table draws no more than this. */
export const LINE = 10_000;

/** What is drawn of a row's line, or of the line of the names, kept for as long as they are. */
const drawnLines = new WeakMap<Cell[] | string[], Shown>();

/**
 * `lineAt` as it is drawn. A line is spelled for this once, however the list is scrolled or the
 * views are exchanged; the comma, which the end of a run may take away, is added apart.
 */
export function lineShown(table: Table, at: number, total: number): Shown {
  const row = table.rows[at - 1];
  const key = at === 0 ? table.columns : row;
  if (!key) return { shown: ']}', more: 0 };
  let found = drawnLines.get(key);
  if (!found) {
    found = kept(row ? rowJson(row) : lineAt(table, 0, total), LINE);
    drawnLines.set(key, found);
  }
  if (!row || at >= total) return found;
  const { shown, more } = found;
  return more ? { shown, more: more + 1 } : { shown: `${shown},`, more };
}

/** An operator up to the list of its children. `profile` is absent from an explained one. */
function operator({ id, name, args, profile }: PlanNode): string {
  const members: [string, string][] = [
    ['id', `${id}`],
    ['name', JSON.stringify(name)],
  ];
  // Before the arguments, which have no bound: a line draws only its beginning.
  if (profile) {
    const { rows, work, timeCoarse } = profile;
    members.push([
      'profile',
      object([
        ['rows', `${rows}`],
        ['work', `${work}`],
        ['time_coarse', JSON.stringify(timeCoarse)],
      ]),
    ]);
  }
  const listed = args.map((arg) =>
    object([
      ['name', JSON.stringify(arg.name)],
      ['value', JSON.stringify(arg.value)],
    ]),
  );
  members.push(['args', list(listed)]);
  // The object is left open: the children come last, so that they can run on.
  return `${object(members).slice(0, -1)},"children":[`;
}

/**
 * One line to open an operator, its children two spaces in under it, one line to close; a leaf is one
 * line. As deep as the plan, which the decoder has bounded.
 */
export function planLines({ segments }: Plan): string[] {
  const lines = ['{"segments":['];
  const add = (nodes: PlanNode[], indent: string) => {
    for (const [n, node] of nodes.entries()) {
      const end = n < nodes.length - 1 ? ',' : '';
      if (node.children.length === 0) {
        lines.push(`${indent}${operator(node)}]}${end}`);
        continue;
      }
      lines.push(`${indent}${operator(node)}`);
      add(node.children, `${indent}  `);
      lines.push(`${indent}]}${end}`);
    }
  };
  add(segments, '  ');
  lines.push(']}');
  return lines;
}
