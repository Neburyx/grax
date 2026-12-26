/** The whole of one value or one line, under the view it was opened from, a part at a time. */
import { type RefObject, useLayoutEffect, useMemo, useState } from 'react';
import { cuts, PART, parts, within } from '../format/text.ts';
import { DbParts, DbText } from './db-text.tsx';

/** A column's name draws no more than this. */
const NAME = 1_000;

interface Props {
  id: number;
  /** What it is of: a row and a column, or a line. */
  title: string;
  text: string;
  /** The text is one string drawn as it is, not spelled with quotes. */
  plain: boolean;
  onClose: () => void;
  /** Holds the button that closes, which takes the focus when the view opens. */
  closer: RefObject<HTMLButtonElement | null>;
}

export function Details({ id, title, text, plain, onClose, closer }: Props) {
  const [part, setPart] = useState(0);
  const whole = useMemo(() => (plain ? [{ text, string: true }] : parts(text)), [text, plain]);
  const at = useMemo(() => cuts(text, PART, plain), [text, plain]);
  const of = at.length - 1;
  const shown = useMemo(() => within(whole, at[part] ?? 0, at[part + 1] ?? 0), [whole, at, part]);
  useLayoutEffect(() => closer.current?.focus(), [closer]);
  const turn = (to: number) => {
    if (to >= 0 && to < of) setPart(to);
  };
  return (
    <section
      className="details"
      aria-label={`Details of result ${id}`}
      onKeyDown={(event) => {
        if (event.key === 'Escape') onClose();
      }}
    >
      <div className="pager">
        <h3>
          <DbText text={title} limit={NAME} />
        </h3>
        <button
          ref={closer}
          type="button"
          onClick={onClose}
          // The `Enter` that opened the view, still held, does not close it.
          onKeyDown={(event) => {
            if (event.repeat && event.key === 'Enter') event.preventDefault();
          }}
        >
          Close details
        </button>
      </div>
      {of > 1 && (
        <div className="pager">
          <button type="button" aria-disabled={part === 0} onClick={() => turn(part - 1)}>
            Previous part
          </button>
          <div className="count">
            Part {part + 1} of {of.toLocaleString('en-US')}
          </div>
          <button type="button" aria-disabled={part === of - 1} onClick={() => turn(part + 1)}>
            Next part
          </button>
        </div>
      )}
      {/* A box of its own for each part, which so begins at its top. */}
      {/* biome-ignore lint/a11y/useSemanticElements: a `fieldset` is for the controls of a form. */}
      <pre
        key={part}
        role="group"
        aria-label={of > 1 ? 'Text' : 'Whole text'}
        // biome-ignore lint/a11y/noNoninteractiveTabindex: a box that scrolls is scrolled by keys too.
        tabIndex={0}
      >
        <DbParts whole={shown} />
      </pre>
    </section>
  );
}
