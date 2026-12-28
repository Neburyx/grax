/** The focus, among rows or lines of which only those in view are in the page. */
import { drawn, HEIGHT, LINE_HEIGHT } from '../format/window.ts';

/**
 * Where a scroll is about to take the focused row or line out of the page, the focus goes to the
 * box: removed with its element, it would be nowhere. `attribute` names the place of each.
 */
export function keepFocus(box: HTMLElement, count: number, attribute: 'data-row' | 'data-line') {
  const held = box.contains(document.activeElement)
    ? document.activeElement?.closest(`[${attribute}]`)
    : null;
  if (!held) return;
  const at = Number(held.getAttribute(attribute));
  const [first, last] = drawn(
    box.scrollTop,
    count,
    attribute === 'data-line' ? LINE_HEIGHT : HEIGHT,
  );
  if (at < first || at >= last) box.focus({ preventScroll: true });
}
