/** A result's rows as a table, of which only those in view are in the page. */
import type { Cell } from '@grax/wire';
import { memo, useLayoutEffect, useRef, useState } from 'react';
import type { Table } from '../format/json.ts';
import { cellText } from '../format/value.ts';
import { drawn, HEIGHT } from '../format/window.ts';
import { DbJson, DbText } from './db-text.tsx';

/** A cell or a column's name draws no more than this. */
const CELL = 1_000;
/** No more columns than this are drawn. */
const COLUMNS = 100;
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

/** Drawn once while it stays in the page: a row that has arrived does not change. */
const Row = memo(function Row({ row, at, across }: { row: Cell[]; at: number; across: number }) {
  return (
    // The first row is the header's.
    <tr aria-rowindex={at + 2}>
      <th scope="row">
        <div className="cell">{at + 1}</div>
      </th>
      {row.slice(0, across).map((cell, n) => (
        // biome-ignore lint/suspicious/noArrayIndexKey: the cells of one row never move.
        <td key={n}>
          <Value cell={cell} />
        </td>
      ))}
    </tr>
  );
});

export function TableView({ id, table, count }: { id: number; table: Table; count: number }) {
  const { columns, rows } = table;
  const across = Math.min(columns.length, COLUMNS);
  const [scrolled, setScrolled] = useState(0);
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
  return (
    <>
      {across < columns.length && (
        <div className="count columns">
          Columns 1–{across} of {columns.length.toLocaleString('en-US')}
        </div>
      )}
      <section
        className="grid"
        // biome-ignore lint/a11y/noNoninteractiveTabindex: a box that scrolls is scrolled by keys too.
        tabIndex={0}
        aria-label={`Result ${id} as a table`}
        onScroll={(event) => setScrolled(event.currentTarget.scrollTop)}
      >
        <table ref={whole} aria-rowcount={count + 1} aria-colcount={columns.length + 1}>
          <colgroup>
            <col className="number" />
            {columns.slice(0, across).map((_, n) => (
              // biome-ignore lint/suspicious/noArrayIndexKey: the columns of one result never move.
              <col key={n} />
            ))}
          </colgroup>
          <thead>
            <tr aria-rowindex={1}>
              <th scope="col">
                <div className="cell">Row</div>
              </th>
              {columns.slice(0, across).map((column, n) => (
                // biome-ignore lint/suspicious/noArrayIndexKey: two columns may have one name.
                <th scope="col" key={n}>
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
              <Row key={first + n} row={row} at={first + n} across={across} />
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
