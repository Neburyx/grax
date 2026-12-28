/**
 * What a wheel does over a drawing: it zooms, unless it is the tail of a scroll of the page that
 * began elsewhere, so that the page can be scrolled past a drawing. Times are the events' own.
 */

/** A wheel that has been still for this long, in milliseconds, is at rest. */
export const REST = 150;

/** How much of the camera's ratio a pixel of wheel is, and the most one event counts for. */
const WHEEL = 0.004;
const WHEEL_MOST = 100;
/** A wheel that counts in lines, or in pages, not pixels. */
const LINE = 16;
const PAGE = 400;

type Turn = Pick<WheelEvent, 'deltaY' | 'deltaMode' | 'ctrlKey' | 'metaKey' | 'timeStamp'>;

export function wheelGuard() {
  let scrolledAt = Number.NEGATIVE_INFINITY;
  return {
    /** Told of each wheel that the page was left to scroll by. */
    scrolled({ deltaY, timeStamp }: Turn): void {
      if (deltaY !== 0) scrolledAt = timeStamp;
    },
    /** By what a wheel over a drawing multiplies the camera's ratio; `null`: it is the page's. */
    over(turn: Turn): number | null {
      const { deltaY, deltaMode, timeStamp } = turn;
      // A wheel that only goes sideways means nothing here.
      if (deltaY === 0) return null;
      if (!turn.ctrlKey && !turn.metaKey && timeStamp - scrolledAt < REST) return null;
      const pixels = deltaY * ([1, LINE, PAGE][deltaMode] ?? 1);
      return Math.exp(Math.max(-WHEEL_MOST, Math.min(WHEEL_MOST, pixels)) * WHEEL);
    },
  };
}
