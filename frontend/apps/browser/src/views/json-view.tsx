/** Lines of JSON, of which only those in view are in the page. */
import { memo, useCallback, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { Lines } from '../format/json.ts';
import { drawn, HEIGHT } from '../format/window.ts';
import { DbJson } from './db-text.tsx';
import { Details } from './details.tsx';
import { keepFocus } from './keep-focus.ts';

/** A line draws no more than this. */
const LINE = 10_000;

/**
 * Spelled once while it stays in the page, however the list is scrolled or grows: `spell` changes
 * only when the lines it has spelled do.
 */
const Line = memo(function Line({ spell, at, onWhole }: LineProps) {
  const text = spell(at);
  return (
    <div className="line" data-line={at}>
      {/* Before the text, which runs on far past the box's edge. */}
      {onWhole && text.length > LINE && (
        <button type="button" aria-label={`Whole line ${at + 1}`} onClick={() => onWhole(at)}>
          Whole line
        </button>
      )}
      <DbJson text={text} limit={LINE} />
    </div>
  );
});

interface LineProps {
  spell: (at: number) => string;
  at: number;
  /** Given where a line that is cut has no other way to be read whole. */
  onWhole?: (at: number) => void;
}

export function JsonView({ id, count, spell, opens }: { id: number; opens?: boolean } & Lines) {
  const [scrolled, setScrolled] = useState(0);
  /** The line whose details are shown. */
  const [open, setOpen] = useState<number>();
  const box = useRef<HTMLElement>(null);
  const closer = useRef<HTMLButtonElement>(null);
  const text = useMemo(() => (open === undefined ? undefined : spell(open)), [open, spell]);
  /** Asked for again, the view that is open takes the focus. */
  const show = useCallback((at: number) => {
    setOpen(at);
    closer.current?.focus();
  }, []);
  const whole = useRef<HTMLDivElement>(null);
  const block = useRef<HTMLDivElement>(null);
  const [first, last] = drawn(scrolled, count);
  // Set on the element by script: the content policy refuses a `style` attribute in markup.
  useLayoutEffect(() => {
    if (whole.current) whole.current.style.height = `${count * HEIGHT}px`;
    if (block.current) block.current.style.transform = `translateY(${first * HEIGHT}px)`;
  }, [count, first]);
  /** To the button that opened them, if it is still there. */
  const close = () => {
    const button = box.current?.querySelector<HTMLElement>(
      `[aria-label="Whole line ${(open ?? 0) + 1}"]`,
    );
    (button ?? box.current)?.focus();
    setOpen(undefined);
  };
  return (
    <>
      <section
        ref={box}
        className="lines"
        // biome-ignore lint/a11y/noNoninteractiveTabindex: a box that scrolls is scrolled by keys too.
        tabIndex={0}
        aria-label={`Result ${id} as JSON`}
        onScroll={(event) => {
          keepFocus(event.currentTarget, count, 'data-line');
          setScrolled(event.currentTarget.scrollTop);
        }}
      >
        <div ref={whole}>
          <div ref={block}>
            {Array.from({ length: last - first }, (_, n) => first + n).map((at) => (
              <Line key={at} spell={spell} at={at} onWhole={opens ? show : undefined} />
            ))}
          </div>
        </div>
      </section>
      {open !== undefined && text !== undefined && (
        <Details
          key={open}
          id={id}
          title={`Line ${(open + 1).toLocaleString('en-US')}`}
          text={text}
          plain={false}
          onClose={close}
          closer={closer}
        />
      )}
    </>
  );
}
