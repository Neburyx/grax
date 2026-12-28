import { expect, it } from 'vitest';
import { inkOn } from '../src/ink.ts';

/** How light a colour is, as WCAG says it. */
function luminance(colour: string): number {
  const [r = 0, g = 0, b = 0] = [1, 3, 5].map((at) => {
    const part = Number.parseInt(colour.slice(at, at + 2), 16) / 255;
    return part <= 0.04045 ? part / 12.92 : ((part + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}
const contrast = (one: string, two: string) => {
  const [high = 0, low = 0] = [luminance(one), luminance(two)].sort((a, b) => b - a);
  return (high + 0.05) / (low + 0.05);
};

it('writes on any colour with a contrast of 4.5 or more', () => {
  const parts = Array.from({ length: 16 }, (_, at) => (at * 17).toString(16).padStart(2, '0'));
  let worst = 21;
  for (const r of parts) {
    for (const g of parts) {
      for (const b of parts) {
        const colour = `#${r}${g}${b}`;
        worst = Math.min(worst, contrast(colour, inkOn(colour)));
      }
    }
  }
  // Every grey, as the turn from white to black lies among them.
  for (let grey = 0; grey < 256; grey++) {
    const colour = `#${grey.toString(16).padStart(2, '0').repeat(3)}`;
    worst = Math.min(worst, contrast(colour, inkOn(colour)));
  }
  expect(worst).toBeGreaterThanOrEqual(4.5);
});
