/** A result's rows as a table, of which only those in view are in the page. */
import type { Cell } from '@grax/wire';
import { type KeyboardEvent, memo, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { Table } from '../format/json.ts';
import { parts, pieces, unsaid } from '../format/text.ts';
import { CELL, cellShown, cellText } from '../format/value.ts';
import { COLUMNS, drawn, HEIGHT, moved, type Place, page } from '../format/window.ts';
import { DbText, DrawnText } from './db-text.tsx';
import { Details, Tokens } from './details.tsx';
import { keepFocus } from './keep-focus.ts';
import type { Tone } from './mark.tsx';

type Kind = 'null' | 'string' | 'boolean' | 'list' | Extract<Cell, { type: string }>['type'];

function kindOf(cell: Cell): Kind {
  if (cell === null) return 'null';
  if (typeof cell === 'string') return 'string';
  if (typeof cell === 'boolean') return 'boolean';
  return Array.isArray(cell) ? 'list' : cell.type;
}

const NAMES: Record<Kind, string> = {
  null: 'null',
  boolean: 'true or false',
  string: 'text',
  int: 'integer',
  float: 'float',
  bytes: 'bytes',
  list: 'list',
  map: 'map',
  node: 'node',
  edge: 'relationship',
  path: 'path',
};

const isNumber = (kind: Kind) => kind === 'int' || kind === 'float';

/** The rows that a column is measured by, the narrowest and widest it gets, and its padding. */
const SAMPLE = 50;
const NARROW = 56;
const WIDE = 340;
const PADDING = 26;
/** A value's details are set out over lines up to this length. */
const SET_OUT = 20_000;

interface Column {
  /** All numbers, or nothing where there is none. */
  numeric: boolean;
  width?: number;
  /** How many rows it was measured by, how often again, and how wide it was before. */
  seen: number;
  again: number;
  least: number;
}

/** By the rows of a result, so that a column is looked at once, however often it is drawn. */
const known = new WeakMap<Cell[][], Map<number, Column>>();

function columnOf(rows: Cell[][], at: number, again = 0, least = 0): Column {
  let columns = known.get(rows);
  if (!columns) {
    columns = new Map();
    known.set(rows, columns);
  }
  let found = columns.get(at);
  if (!found) {
    const kinds = rows.slice(0, SAMPLE).map((row) => kindOf(row[at] ?? null));
    const numeric =
      kinds.some(isNumber) && kinds.every((kind) => kind === 'null' || isNumber(kind));
    found = { numeric, seen: Math.min(rows.length, SAMPLE), again, least };
    // With no rows yet there is nothing to go by.
    if (rows.length > 0) columns.set(at, found);
  }
  return found;
}

/**
 * Has a column that was measured by few rows measured again: once when twice as many have come, and
 * once when all that it is measured by have. Whether it has.
 */
function outgrown(rows: Cell[][], at: number, count: number): boolean {
  const column = known.get(rows)?.get(at);
  if (!column || column.seen >= SAMPLE) return false;
  if (count < SAMPLE && (column.again > 0 || count < 2 * column.seen)) return false;
  known.get(rows)?.delete(at);
  columnOf(rows, at, column.again + 1, column.width ?? column.least);
  return true;
}

/** The width of a column, from its name and its first rows, as the styles draw them. */
function widthOf(pen: CanvasRenderingContext2D, table: Table, at: number, box: Element): number {
  const column = columnOf(table.rows, at);
  if (column.width !== undefined) return column.width;
  const style = getComputedStyle(box);
  const mono = style.getPropertyValue('--mono');
  const ui = style.getPropertyValue('--font');
  const wide = (font: string, text: string) => {
    pen.font = font;
    const seen = pieces(text.slice(0, 100)).map((piece) => piece.text);
    return pen.measureText(seen.join('')).width;
  };
  let most = wide(`600 12px ${mono}`, table.columns[at] ?? '');
  for (const row of table.rows.slice(0, SAMPLE)) {
    const kind = kindOf(row[at] ?? null);
    const plain = kind === 'string' || kind === 'null' || kind === 'boolean';
    const font = plain ? `${kind === 'boolean' ? 600 : 400} 13px ${ui}` : `12px ${mono}`;
    most = Math.max(most, wide(font, cellShown(row, at).shown));
  }
  // Never narrower than it was: what is being read does not move back.
  const width = Math.max(column.least, Math.min(WIDE, Math.max(NARROW, Math.ceil(most) + PADDING)));
  if (table.rows.length > 0) column.width = width;
  return width;
}

/** A list or a map over several lines: only white space is added, and none within a string. */
function setOut(text: string): string {
  let depth = 0;
  const line = () => `\n${'  '.repeat(depth)}`;
  return parts(text)
    .map((part) =>
      part.string
        ? part.text
        : part.text.replace(/\[\]|\{\}|[[{]|[\]}]|, /g, (mark) => {
            if (mark === '[]' || mark === '{}') return mark;
            if (mark === ', ') return `,${line()}`;
            if (mark === '[' || mark === '{') {
              depth++;
              return `${mark}${line()}`;
            }
            depth = Math.max(0, depth - 1);
            return `${line()}${mark}`;
          }),
    )
    .join('');
}

const Value = memo(function Value({ row, column }: { row: Cell[]; column: number }) {
  const { shown, more, quoted } = cellShown(row, column);
  const kind = kindOf(row[column] ?? null);
  if (kind === 'list' || kind === 'map' || kind === 'node' || kind === 'edge' || kind === 'path') {
    return (
      <div className="cell mono">
        <Tokens whole={parts(shown)} />
        {more > 0 && <span className="more">{unsaid(more)}</span>}
      </div>
    );
  }
  if (kind === 'bytes') {
    return (
      <div className="cell mono">
        <span className="quiet">{shown.slice(0, 6)}</span>
        <DrawnText shown={shown.slice(6)} more={more} />
      </div>
    );
  }
  let look = isNumber(kind) ? 'mono' : '';
  // A cell that is one string, in quotes or not, is cut as that string reads.
  if (kind === 'string') look = quoted ? 'string tok-string' : 'string';
  if (kind === 'null') look = 'nul';
  if (kind === 'boolean') look = 'tok-keyword';
  return (
    <div className={`cell ${look}`}>
      <DrawnText shown={shown} more={more} />
    </div>
  );
});

interface RowProps {
  row: Cell[];
  at: number;
  /** The first column drawn and the one past the last. */
  start: number;
  end: number;
  /** The column of the cell of this row that is in the Tab order, if one is. */
  stop?: number | undefined;
  /** The column of the cell of this row whose details are shown, if one is. */
  chosen?: number | undefined;
  /** For each column drawn, whether it is one of numbers. */
  numeric: boolean[];
}

/** Drawn once while it stays in the page and its columns do: a row that has arrived is as it was. */
const Row = memo(function Row({ row, at, start, end, stop, chosen, numeric }: RowProps) {
  return (
    // The first row is the header's.
    <tr aria-rowindex={at + 2}>
      <th scope="row" aria-colindex={1}>
        <div className="cell">{at + 1}</div>
      </th>
      {row.slice(start, end).map((_, n) => (
        <td
          // biome-ignore lint/suspicious/noArrayIndexKey: a cell is known by its column.
          key={start + n}
          aria-colindex={start + n + 2}
          data-row={at}
          data-column={start + n}
          className={`${numeric[n] ? 'n' : ''}${start + n === chosen ? ' on' : ''}`}
          tabIndex={start + n === stop ? 0 : -1}
        >
          <Value row={row} column={start + n} />
        </td>
      ))}
    </tr>
  );
});

interface Props {
  id: number;
  table: Table;
  count: number;
  /** The first column of the page shown. */
  from: number;
  onFrom: (from: number) => void;
  short?: Tone;
}

export function TableView({ id, table, count, from, onFrom, short }: Props) {
  const { columns, rows } = table;
  const [start, end] = page(from, columns.length);
  const across = end - start;
  const [scrolled, setScrolled] = useState(0);
  const box = useRef<HTMLElement>(null);
  const whole = useRef<HTMLTableElement>(null);
  const above = useRef<HTMLTableCellElement>(null);
  const below = useRef<HTMLTableCellElement>(null);
  const [first, last] = drawn(scrolled, count);
  /** The cell last focused, or the first. */
  const [active, setActive] = useState<Place>({ row: 0, column: 0 });
  /** The cell whose details are shown. */
  const [open, setOpen] = useState<Place>();
  const closer = useRef<HTMLButtonElement>(null);
  /** A cell that takes the focus once it is in the page. */
  const next = useRef<Place>(null);
  // The same cell of another page of columns stands in for one that is not of this page.
  const column = Math.min(Math.max(active.column, start), end - 1);
  const stops = active.row >= first && active.row < last;
  /** The row is scrolled into the page first: a cell that is not in it cannot take the focus. */
  const go = (place: Place) => {
    const element = box.current;
    if (!element) return;
    const top = place.row * HEIGHT;
    // The header stands over the first 30px of the box.
    const bottom = top + 2 * HEIGHT - element.clientHeight;
    element.scrollTop = Math.min(Math.max(element.scrollTop, bottom), top);
    setScrolled(element.scrollTop);
    setActive(place);
    next.current = place;
  };
  const cellOf = (target: EventTarget) => {
    const cell = (target as HTMLElement).closest<HTMLElement>('td[data-row]');
    return cell
      ? { row: Number(cell.dataset.row), column: Number(cell.dataset.column) }
      : undefined;
  };
  /** Asked for again, the view that is open takes the focus. */
  const show = (place: Place) => {
    if (open?.row === place.row && open.column === place.column) closer.current?.focus();
    else setOpen(place);
  };
  const keys = (event: KeyboardEvent) => {
    const from = cellOf(event.target);
    if (!from || event.altKey || event.shiftKey) return;
    if (event.key === 'Enter') {
      event.preventDefault();
      if (!event.repeat) show(from);
      return;
    }
    const to = moved(event.key, event.ctrlKey || event.metaKey, from, {
      rows: count,
      start,
      end,
    });
    if (!to) return;
    event.preventDefault();
    go(to);
  };
  /** Back to the cell, on the page of columns that holds it. */
  const close = () => {
    if (!open) return;
    onFrom(open.column - (open.column % COLUMNS));
    go(open);
    setOpen(undefined);
  };
  const shown = useMemo(() => {
    if (!open) return;
    const cell = rows[open.row]?.[open.column] ?? null;
    const kind = kindOf(cell);
    const { text, quoted } = cellText(cell);
    const over = (kind === 'list' || kind === 'map') && text.length <= SET_OUT;
    return { text: over ? setOut(text) : text, quoted, kind };
  }, [open, rows]);
  const some = count > 0;
  /** Rises each time that columns are measured again. */
  const [measure, setMeasure] = useState(0);
  // Not while the table is being read: scrolled, with the focus in it, or with details open.
  useLayoutEffect(() => {
    const element = box.current;
    if (!element || open || element.contains(document.activeElement)) return;
    if (element.scrollTop > 0 || element.scrollLeft > 0) return;
    let changed = false;
    for (let n = start; n < end; n++) changed = outgrown(rows, n, count) || changed;
    if (changed) setMeasure((times) => times + 1);
  }, [rows, start, end, count, open]);
  // biome-ignore lint/correctness/useExhaustiveDependencies: looked at again when rows first come.
  const numeric = useMemo(
    () => Array.from({ length: across }, (_, n) => columnOf(rows, start + n).numeric),
    [rows, start, across, some, measure],
  );
  /** Wide enough for the last row's number. */
  const number = Math.max(36, 21 + String(count).length * 8);
  // Set on the elements by script: the content policy refuses a `style` attribute in markup.
  // The last column has no width of its own, and so takes what the others leave of the box.
  // biome-ignore lint/correctness/useExhaustiveDependencies: measured again when rows first come.
  useLayoutEffect(() => {
    const element = box.current;
    const grid = whole.current;
    const pen = document.createElement('canvas').getContext('2d');
    if (!element || !grid || !pen) return;
    const cols = grid.querySelectorAll('col');
    let total = number;
    for (let n = 0; n < across; n++) {
      const width = widthOf(pen, table, start + n, element);
      total += width;
      const col = cols[n + 1];
      if (col) col.style.width = n === across - 1 ? '' : `${width}px`;
    }
    if (cols[0]) cols[0].style.width = `${number}px`;
    grid.style.width = `max(100%, ${total}px)`;
    element.style.scrollPaddingLeft = `${number}px`;
  }, [table, start, across, number, some, measure]);
  // The chosen cell stays in sight when the box narrows for its details.
  useLayoutEffect(() => {
    if (!open) return;
    box.current?.querySelector('td.on')?.scrollIntoView({ block: 'nearest', inline: 'nearest' });
  }, [open]);
  useLayoutEffect(() => {
    if (above.current) above.current.style.height = `${first * HEIGHT}px`;
    if (below.current) below.current.style.height = `${(count - last) * HEIGHT}px`;
  }, [count, first, last]);
  // After the heights, which say where each row stands: before them a focus would scroll astray.
  useLayoutEffect(() => {
    const place = next.current;
    if (!place) return;
    const cell = box.current?.querySelector<HTMLElement>(
      `[data-row="${place.row}"][data-column="${place.column}"]`,
    );
    if (!cell) return;
    next.current = null;
    cell.focus({ preventScroll: true });
    // A focus alone leaves a cell that is partly in the box where it is; this one brings all of it
    // clear of the names and the row numbers, which the styles' scroll padding says.
    cell.scrollIntoView({ block: 'nearest', inline: 'nearest' });
  });
  /** Another page is read from its left edge; the rows stay where they are. */
  const turn = (to: number) => {
    if (to < 0 || to >= columns.length) return;
    if (box.current) box.current.scrollLeft = 0;
    onFrom(to);
  };
  const said = (n: number) => n.toLocaleString('en-US');
  return (
    <>
      {columns.length > COLUMNS && (
        <div className="pager">
          <button
            type="button"
            aria-label={`Previous columns of result ${id}`}
            // Not `disabled`, which would drop the focus at an end.
            aria-disabled={start === 0}
            onClick={() => turn(start - COLUMNS)}
          >
            Previous
          </button>
          {/* An `output` is read out when it changes: the columns of another page. */}
          <output className="count columns">
            Columns {said(start + 1)}–{said(end)} of {said(columns.length)}
          </output>
          <button
            type="button"
            aria-label={`Next columns of result ${id}`}
            aria-disabled={end === columns.length}
            onClick={() => turn(start + COLUMNS)}
          >
            Next
          </button>
        </div>
      )}
      <div className={open ? 'split open' : 'split'}>
        <section
          ref={box}
          className="grid"
          // One stop for Tab: a cell, or the box while that cell is not in the page.
          tabIndex={stops ? -1 : 0}
          aria-label={`Result ${id} as a table`}
          onScroll={(event) => {
            keepFocus(event.currentTarget, count, 'data-row');
            setScrolled(event.currentTarget.scrollTop);
          }}
        >
          <table
            ref={whole}
            // biome-ignore lint/a11y/noNoninteractiveElementToInteractiveRole: its cells move by keys.
            role="grid"
            aria-rowcount={count + 1}
            aria-colcount={columns.length + 1}
            onKeyDown={keys}
            onFocus={(event) => {
              const place = cellOf(event.target);
              if (place) setActive(place);
            }}
            onClick={(event) => {
              const place = cellOf(event.target);
              if (place) show(place);
            }}
          >
            <colgroup>
              <col className="number" />
              {columns.slice(start, end).map((_, n) => (
                // biome-ignore lint/suspicious/noArrayIndexKey: a column is known by its place.
                <col key={start + n} />
              ))}
            </colgroup>
            <thead>
              <tr aria-rowindex={1}>
                <th scope="col" aria-colindex={1}>
                  <div className="cell">
                    <span className="sr">Row</span>
                  </div>
                </th>
                {columns.slice(start, end).map((column, n) => (
                  <th
                    scope="col"
                    // biome-ignore lint/suspicious/noArrayIndexKey: two columns may have one name.
                    key={start + n}
                    aria-colindex={start + n + 2}
                    className={numeric[n] ? 'n' : undefined}
                  >
                    <div className="cell">
                      <DbText text={column} limit={CELL} />
                    </div>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {/* The height of the rows that are not in the page, above and below. */}
              {/* biome-ignore lint/a11y/noAriaHiddenOnFocusable: a row is not focusable. */}
              <tr aria-hidden="true">
                <td ref={above} colSpan={across + 1} />
              </tr>
              {rows.slice(first, last).map((row, n) => (
                <Row
                  // biome-ignore lint/suspicious/noArrayIndexKey: a row is known by its place.
                  key={first + n}
                  row={row}
                  at={first + n}
                  start={start}
                  end={end}
                  stop={first + n === active.row ? column : undefined}
                  chosen={open && first + n === open.row ? open.column : undefined}
                  numeric={numeric}
                />
              ))}
              {/* biome-ignore lint/a11y/noAriaHiddenOnFocusable: a row is not focusable. */}
              <tr aria-hidden="true">
                <td ref={below} colSpan={across + 1} />
              </tr>
            </tbody>
          </table>
          {/* Not a row of the table: its rows are counted, and moved through by keys. */}
          {short && <div className={`stops t-${short}`}>Rows stop here</div>}
        </section>
        {open && shown && (
          <Details
            key={`${open.row}:${open.column}`}
            id={id}
            title={columns[open.column] ?? ''}
            where={`Row ${(open.row + 1).toLocaleString('en-US')}, ${columns[open.column]}`}
            kind={NAMES[shown.kind]}
            text={shown.text}
            plain={!shown.quoted}
            onClose={close}
            closer={closer}
          />
        )}
      </div>
    </>
  );
}
