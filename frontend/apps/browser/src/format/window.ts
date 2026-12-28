/** Which lines of a long list are drawn: those in view, and a few on each side. */
export const HEIGHT = 30;
/** The height of a line of JSON. */
export const LINE_HEIGHT = 20;
/** As tall as a list's box gets. */
export const VIEW = 430;
const EXTRA = 12;

/** The first line drawn and the one past the last. */
export function drawn(scrolled: number, count: number, height = HEIGHT): [number, number] {
  const last = Math.min(count, Math.ceil((scrolled + VIEW) / height) + EXTRA);
  // A list that got shorter under a scrolled box still draws its end.
  const first = Math.max(0, Math.min(Math.floor(scrolled / height), last - 1) - EXTRA);
  return [first, last];
}

/** No more columns of a table than this are drawn at once. */
export const COLUMNS = 100;

/** The page of columns that starts at `from`: its first and the one past its last. */
export function page(from: number, total: number): [number, number] {
  return [from, Math.min(total, from + COLUMNS)];
}

/** The rows that PageUp and PageDown move by: about as many as are in view. */
const LEAP = 9;

export interface Place {
  row: number;
  column: number;
}

/**
 * Where a key takes the grid from a cell, within the rows there are and the page of columns. `far`
 * is Ctrl or Cmd, which Home and End alone use here.
 */
export function moved(
  key: string,
  far: boolean,
  { row, column }: Place,
  { rows, start, end }: { rows: number; start: number; end: number },
): Place | undefined {
  if (far && key !== 'Home' && key !== 'End') return undefined;
  const to = (r: number, c: number): Place => ({
    row: Math.min(Math.max(r, 0), rows - 1),
    column: Math.min(Math.max(c, start), end - 1),
  });
  switch (key) {
    case 'ArrowUp':
      return to(row - 1, column);
    case 'ArrowDown':
      return to(row + 1, column);
    case 'ArrowLeft':
      return to(row, column - 1);
    case 'ArrowRight':
      return to(row, column + 1);
    case 'PageUp':
      return to(row - LEAP, column);
    case 'PageDown':
      return to(row + LEAP, column);
    case 'Home':
      return far ? to(0, column) : to(row, start);
    case 'End':
      return far ? to(rows - 1, column) : to(row, end - 1);
    default:
      return undefined;
  }
}
