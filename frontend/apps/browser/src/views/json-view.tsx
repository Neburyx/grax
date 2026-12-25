/** Lines of JSON, of which only those in view are in the page. */
import { memo, useCallback, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { Lines } from '../format/json.ts';
import { parts, unsaid } from '../format/text.ts';
import { drawn, LINE_HEIGHT } from '../format/window.ts';
import { Details, Tokens } from './details.tsx';
import { keepFocus } from './keep-focus.ts';

/**
 * Drawn once while it stays in the page, however the list is scrolled or grows: `draw` changes only
 * when the lines it has given do.
 */
const Line = memo(function Line({ draw, at, onWhole }: LineProps) {
  const { shown, more } = draw(at);
  return (
    // A row of a table is set in under the names; the text is as it was.
    <div className={shown.startsWith('[') ? 'line row' : 'line'} data-line={at}>
      {/* Before the text, which runs on far past the box's edge. */}
      {more > 0 && (
        <button type="button" aria-label={`Whole line ${at + 1}`} onClick={() => onWhole(at)}>
          Whole line
        </button>
      )}
      <Tokens whole={parts(shown)} />
      {more > 0 && <span className="more">{unsaid(more)}</span>}
    </div>
  );
});

interface LineProps {
  draw: Lines['draw'];
  at: number;
  onWhole: (at: number) => void;
}

export function JsonView({ id, count, spell, draw }: { id: number } & Lines) {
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
  const [first, last] = drawn(scrolled, count, LINE_HEIGHT);
  // Set on the element by script: the content policy refuses a `style` attribute in markup.
  useLayoutEffect(() => {
    if (whole.current) whole.current.style.height = `${count * LINE_HEIGHT}px`;
    if (block.current) block.current.style.transform = `translateY(${first * LINE_HEIGHT}px)`;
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
    <div className={open === undefined ? 'split' : 'split open'}>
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
              <Line key={at} draw={draw} at={at} onWhole={show} />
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
    </div>
  );
}
