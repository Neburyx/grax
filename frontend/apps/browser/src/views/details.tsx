/** The whole of one value or one line, beside the view it was opened from, a part at a time. */
import { type RefObject, useLayoutEffect, useMemo, useState } from 'react';
import { cuts, PART, type Part, parts, pieces, within } from '../format/text.ts';
import { DbText, DrawnText } from './db-text.tsx';
import { IconButton } from './icon.tsx';

/** A column's name draws no more than this. */
const NAME = 1_000;

/** Numbers and words outside strings; an id before a colon is left as it is. */
const WORD =
  /(?<![\w.])(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|-?Infinity|NaN|true|false|null)(?![\w.:])/;

/** A longer part is drawn plainly: an element for each number would be too many. */
const COLOURED = 2_000;

const escaped = (text: string) =>
  pieces(text).map((piece, at) =>
    piece.escaped ? (
      // biome-ignore lint/suspicious/noArrayIndexKey: the pieces of one text never move.
      <span className="escaped" key={at}>
        {piece.text}
      </span>
    ) : (
      piece.text
    ),
  );

/**
 * The parts of a value or a line in the colours of the editor, left to right, each string isolated.
 * The text is the same, character for character.
 */
export function Tokens({ whole }: { whole: Part[] }) {
  return (
    <span className="tokens" dir="ltr">
      {whole.map(({ text, string }, at) => {
        if (string) {
          const key = whole[at + 1]?.text.startsWith(':');
          return (
            // biome-ignore lint/suspicious/noArrayIndexKey: the parts of one text never move.
            <span className={key ? 'tok-keyword' : 'tok-string'} key={at}>
              <DrawnText shown={text} more={0} />
            </span>
          );
        }
        if (text.length > COLOURED) return escaped(text);
        // The split keeps what it splits at: every other piece is a number or a word.
        return text.split(WORD).map((piece, n) =>
          n % 2 === 0 ? (
            escaped(piece)
          ) : (
            // biome-ignore lint/suspicious/noArrayIndexKey: the pieces of one text never move.
            <span className={/\d|NaN|Inf/.test(piece) ? 'tok-number' : 'nul'} key={`${at}.${n}`}>
              {piece}
            </span>
          ),
        );
      })}
    </span>
  );
}

interface Props {
  id: number;
  /** What it is of: a column's name, or a line. */
  title: string;
  /** Where in the result, under the title. */
  where?: string | undefined;
  /** The kind of the value. */
  kind?: string | undefined;
  text: string;
  /** The text is one string drawn as it is, not spelled with quotes. */
  plain: boolean;
  onClose: () => void;
  /** Holds the button that closes, which takes the focus when the view opens. */
  closer: RefObject<HTMLButtonElement | null>;
}

export function Details({ id, title, where, kind, text, plain, onClose, closer }: Props) {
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
      <header>
        <h3>
          <DbText text={title} limit={NAME} />
        </h3>
        <IconButton
          icon="close"
          label="Close details"
          ref={closer}
          onClick={onClose}
          // The `Enter` that opened the view, still held, does not close it.
          onKeyDown={(event) => {
            if (event.repeat && event.key === 'Enter') event.preventDefault();
          }}
        />
      </header>
      {where && (
        <p>
          <DbText text={where} limit={NAME} />
        </p>
      )}
      {kind && <p>{kind}</p>}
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
        {plain ? <DrawnText shown={shown[0]?.text ?? ''} more={0} /> : <Tokens whole={shown} />}
      </pre>
    </section>
  );
}
