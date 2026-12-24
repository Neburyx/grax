/** Lines of JSON, of which only those in view are in the page. */
import { memo, useLayoutEffect, useRef, useState } from 'react';
import type { Lines } from '../format/json.ts';
import { drawn, HEIGHT } from '../format/window.ts';
import { DbJson } from './db-text.tsx';

/** A line draws no more than this. */
const LINE = 10_000;

/**
 * Spelled once while it stays in the page, however the list is scrolled or grows: `spell` changes
 * only when the lines it has spelled do.
 */
const Line = memo(function Line({ spell, at }: { spell: (at: number) => string; at: number }) {
  return (
    <div className="line">
      <DbJson text={spell(at)} limit={LINE} />
    </div>
  );
});

export function JsonView({ id, count, spell }: { id: number } & Lines) {
  const [scrolled, setScrolled] = useState(0);
  const whole = useRef<HTMLDivElement>(null);
  const block = useRef<HTMLDivElement>(null);
  const [first, last] = drawn(scrolled, count);
  // Set on the element by script: the content policy refuses a `style` attribute in markup.
  useLayoutEffect(() => {
    if (whole.current) whole.current.style.height = `${count * HEIGHT}px`;
    if (block.current) block.current.style.transform = `translateY(${first * HEIGHT}px)`;
  }, [count, first]);
  return (
    <section
      className="lines"
      // biome-ignore lint/a11y/noNoninteractiveTabindex: a box that scrolls is scrolled by keys too.
      tabIndex={0}
      aria-label={`Result ${id} as JSON`}
      onScroll={(event) => setScrolled(event.currentTarget.scrollTop)}
    >
      <div ref={whole}>
        <div ref={block}>
          {Array.from({ length: last - first }, (_, n) => first + n).map((at) => (
            <Line key={at} spell={spell} at={at} />
          ))}
        </div>
      </div>
    </section>
  );
}
