/** A result's rows as a table, of which only those in view are in the page. */
import type { Cell } from '@grax/wire';
import { type KeyboardEvent, memo, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { Table } from '../format/json.ts';
import { CELL, cellShown, cellText } from '../format/value.ts';
import { COLUMNS, drawn, HEIGHT, moved, type Place, page } from '../format/window.ts';
import { DbText, DrawnJson, DrawnText } from './db-text.tsx';
import { Details } from './details.tsx';
import { keepFocus } from './keep-focus.ts';
import type { Tone } from './mark.tsx';

/** The widths of the column of row numbers and of each other one, as the styles have them. */
const NUMBER = 64;
const WIDTH = 200;

const Value = memo(function Value({ row, column }: { row: Cell[]; column: number }) {
  const { shown, more, quoted } = cellShown(row, column);
  const Drawn = quoted ? DrawnJson : DrawnText;
  // A cell that is one string, in quotes or not, is cut as that string reads.
  return (
    <div className={typeof row[column] === 'string' ? 'cell string' : 'cell'}>
      <Drawn shown={shown} more={more} />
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
  stop?: number;
}

/** Drawn once while it stays in the page and its columns do: a row that has arrived is as it was. */
const Row = memo(function Row({ row, at, start, end, stop }: RowProps) {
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
  const shown = useMemo(
    () => open && cellText(rows[open.row]?.[open.column] ?? null),
    [open, rows],
  );
  // Set on the elements by script: the content policy refuses a `style` attribute in markup.
  useLayoutEffect(() => {
    if (whole.current) whole.current.style.width = `${NUMBER + across * WIDTH}px`;
    if (above.current) above.current.style.height = `${first * HEIGHT}px`;
    if (below.current) below.current.style.height = `${(count - last) * HEIGHT}px`;
  }, [across, count, first, last]);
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
                <div className="cell">Row</div>
              </th>
              {columns.slice(start, end).map((column, n) => (
                // biome-ignore lint/suspicious/noArrayIndexKey: two columns may have one name.
                <th scope="col" key={start + n} aria-colindex={start + n + 2}>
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
          title={`Row ${(open.row + 1).toLocaleString('en-US')}, ${columns[open.column]}`}
          text={shown.text}
          plain={!shown.quoted}
          onClose={close}
          closer={closer}
        />
      )}
    </>
  );
}
