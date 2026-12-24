/** A table as lines of JSON, of which only those in view are in the page. */
import { memo, useLayoutEffect, useRef, useState } from 'react';
import { lineAt, lineCount, type Table } from '../format/json.ts';
import { drawn, HEIGHT } from '../format/window.ts';
import { DbJson } from './db-text.tsx';

/** A line draws no more than this. */
const LINE = 10_000;

/** Spelled once, however often the list is scrolled while it stays in the page. */
const Line = memo(function Line({ table, at }: { table: Table; at: number }) {
  return (
    <div className="line">
      <DbJson text={lineAt(table, at)} limit={LINE} />
    </div>
  );
});

export function JsonView({ id, table }: { id: number; table: Table }) {
  const [scrolled, setScrolled] = useState(0);
  const whole = useRef<HTMLDivElement>(null);
  const block = useRef<HTMLDivElement>(null);
  const count = lineCount(table);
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
            <Line key={at} table={table} at={at} />
          ))}
        </div>
      </div>
    </section>
  );
}
