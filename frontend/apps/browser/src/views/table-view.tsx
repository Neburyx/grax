/** A result's rows as a table, of which only those in view are in the page. */
import type { Cell } from '@grax/wire';
import { memo, useLayoutEffect, useRef, useState } from 'react';
import type { Table } from '../format/json.ts';
import { cellText } from '../format/value.ts';
import { COLUMNS, drawn, HEIGHT, page } from '../format/window.ts';
import { DbJson, DbText } from './db-text.tsx';

/** A cell or a column's name draws no more than this. */
const CELL = 1_000;
/** The widths of the column of row numbers and of each other one, as the styles have them. */
const NUMBER = 64;
const WIDTH = 200;

function Value({ cell }: { cell: Cell }) {
  const { text, quoted } = cellText(cell);
  const Drawn = quoted ? DbJson : DbText;
  // A cell that is one string, in quotes or not, is cut as that string reads.
  return (
    <div className={typeof cell === 'string' ? 'cell string' : 'cell'}>
      <Drawn text={text} limit={CELL} />
    </div>
  );
}

interface RowProps {
  row: Cell[];
  at: number;
  /** The first column drawn and the one past the last. */
  start: number;
  end: number;
}

/** Drawn once while it stays in the page and its columns do: a row that has arrived is as it was. */
const Row = memo(function Row({ row, at, start, end }: RowProps) {
  return (
    // The first row is the header's.
    <tr aria-rowindex={at + 2}>
      <th scope="row" aria-colindex={1}>
        <div className="cell">{at + 1}</div>
      </th>
      {row.slice(start, end).map((cell, n) => (
        // biome-ignore lint/suspicious/noArrayIndexKey: a cell is known by its column.
        <td key={start + n} aria-colindex={start + n + 2}>
          <Value cell={cell} />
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
}

export function TableView({ id, table, count, from, onFrom }: Props) {
  const { columns, rows } = table;
  const [start, end] = page(from, columns.length);
  const across = end - start;
  const [scrolled, setScrolled] = useState(0);
  const box = useRef<HTMLElement>(null);
  const whole = useRef<HTMLTableElement>(null);
  const above = useRef<HTMLTableCellElement>(null);
  const below = useRef<HTMLTableCellElement>(null);
  const [first, last] = drawn(scrolled, count);
  // Set on the elements by script: the content policy refuses a `style` attribute in markup.
  useLayoutEffect(() => {
    if (whole.current) whole.current.style.width = `${NUMBER + across * WIDTH}px`;
    if (above.current) above.current.style.height = `${first * HEIGHT}px`;
    if (below.current) below.current.style.height = `${(count - last) * HEIGHT}px`;
  }, [across, count, first, last]);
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
          <div className="count columns">
            Columns {said(start + 1)}–{said(end)} of {said(columns.length)}
          </div>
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
        // biome-ignore lint/a11y/noNoninteractiveTabindex: a box that scrolls is scrolled by keys too.
        tabIndex={0}
        aria-label={`Result ${id} as a table`}
        onScroll={(event) => setScrolled(event.currentTarget.scrollTop)}
      >
        <table ref={whole} aria-rowcount={count + 1} aria-colcount={columns.length + 1}>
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
              // biome-ignore lint/suspicious/noArrayIndexKey: a row is known by its place.
              <Row key={first + n} row={row} at={first + n} start={start} end={end} />
            ))}
            {/* biome-ignore lint/a11y/noAriaHiddenOnFocusable: a row is not focusable. */}
            <tr aria-hidden="true">
              <td ref={below} colSpan={across + 1} />
            </tr>
          </tbody>
        </table>
      </section>
    </>
  );
}
