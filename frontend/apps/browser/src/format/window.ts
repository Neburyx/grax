/** Which lines of a long list are drawn: those in view, and a few on each side. */
export const HEIGHT = 30;
/** As tall as a list's box gets. */
export const VIEW = 300;
const EXTRA = 12;

/** The first line drawn and the one past the last. */
export function drawn(scrolled: number, count: number): [number, number] {
  const last = Math.min(count, Math.ceil((scrolled + VIEW) / HEIGHT) + EXTRA);
  // A list that got shorter under a scrolled box still draws its end.
  const first = Math.max(0, Math.min(Math.floor(scrolled / HEIGHT), last - 1) - EXTRA);
  return [first, last];
}

/** No more columns of a table than this are drawn at once. */
export const COLUMNS = 100;

/** The page of columns that starts at `from`: its first and the one past its last. */
export function page(from: number, total: number): [number, number] {
  return [from, Math.min(total, from + COLUMNS)];
}
