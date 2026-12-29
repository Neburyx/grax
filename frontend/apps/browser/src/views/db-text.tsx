import { tokens } from '@grax/language';
import { memo, type ReactNode, useLayoutEffect, useRef, useState } from 'react';
import { bounded, type Part, parts, pieces, type Shown, unsaid } from '../format/text.ts';

/** A text with what cannot be seen in it as its escape. */
function Escaped({ text }: { text: string }) {
  return pieces(text).map((piece, at) =>
    piece.escaped ? (
      // biome-ignore lint/suspicious/noArrayIndexKey: the pieces of one text never move.
      <span className="escaped" key={at}>
        {piece.text}
      </span>
    ) : (
      piece.text
    ),
  );
}

/** Its direction is its own: it reorders nothing around it. */
const Isolated = ({ text, dir }: { text: string; dir?: 'ltr' }) => (
  <bdi dir={dir}>
    <Escaped text={text} />
  </bdi>
);

const More = ({ more }: { more: number }) =>
  more > 0 && <span className="more">{unsaid(more)}</span>;

interface Props {
  text: string;
  limit: number;
}

/**
 * Text from a statement or from the server: only ever text, its controls as escapes, and no more of
 * it than `limit`.
 */
export function DbText({ text, limit }: Props) {
  return <DrawnText {...bounded(text, limit)} />;
}

/** The same, of a beginning already cut. */
export function DrawnText({ shown, more }: Shown) {
  return (
    <>
      <Isolated text={shown} />
      <More more={more} />
    </>
  );
}

/**
 * A line of JSON, left to right, with each string isolated: letters of a right-to-left script in
 * one value move nothing of the next.
 */
export function DrawnJson({ shown, more }: Shown) {
  return (
    <span dir="ltr">
      {parts(shown).map((part, at) =>
        // biome-ignore lint/suspicious/noArrayIndexKey: the parts of one line never move.
        part.string ? <Isolated key={at} text={part.text} /> : part.text,
      )}
      <More more={more} />
    </span>
  );
}

/**
 * A box that is a Tab stop while it has more than it shows. Browsers differ on whether such a box
 * is one by itself.
 */
function useScrollStop() {
  const box = useRef<HTMLSpanElement>(null);
  useLayoutEffect(() => {
    const element = box.current;
    if (!element) return;
    const watch = new ResizeObserver(() => {
      if (element.scrollHeight > element.clientHeight) element.tabIndex = 0;
      // Never from under the focus.
      else if (document.activeElement !== element) element.removeAttribute('tabindex');
    });
    watch.observe(element);
    return () => watch.disconnect();
  }, []);
  return box;
}

/** Whether a text on one line does not show all of itself. */
function useCut(box: { current: HTMLElement | null }, always: boolean, open: boolean) {
  const [cut, setCut] = useState(false);
  useLayoutEffect(() => {
    const element = box.current;
    // Open, it keeps what it was found to be: the button that closes it stays.
    if (!element || open) return;
    const look = () => setCut(always || element.scrollWidth > element.clientWidth);
    look();
    const watch = new ResizeObserver(look);
    watch.observe(element);
    return () => watch.disconnect();
  }, [box, always, open]);
  return cut;
}

/**
 * A statement in the colours of the editor, on one line that is cut with an ellipsis. Where it does
 * not all show, a press opens it whole.
 */
export function DbStatement({ text, limit, name }: Props & { name: string }) {
  const box = useScrollStop();
  const { shown, more } = bounded(text, limit);
  const [open, setOpen] = useState(false);
  const cut = useCut(box, more > 0 || shown.includes('\n'), open);
  const press = open ? 'Show one line' : 'Show the whole statement';
  return (
    <pre className={open ? 'open' : undefined}>
      {/* biome-ignore lint/a11y/useSemanticElements: a `fieldset` is for the controls of a form. */}
      <span ref={box} className="statement" dir="ltr" role="group" aria-label={name}>
        <DbColoured text={shown} />
      </span>
      <More more={more} />
      {/* Over the line while it is closed, so that a press anywhere on it opens it. */}
      {cut && (
        <button
          type="button"
          className="whole"
          aria-label={`${press}: ${name}`}
          aria-expanded={open}
          title={press}
          onClick={({ detail }) => {
            if (detail <= 1) setOpen(!open);
          }}
          onKeyDown={(event) => {
            if (event.repeat && event.key === 'Enter') event.preventDefault();
          }}
        >
          {open ? 'Show one line' : null}
        </button>
      )}
    </pre>
  );
}

/**
 * A statement, or its beginning, in the colours of the editor: left to right, its controls as
 * escapes, each string isolated.
 */
export const DbColoured = memo(function DbColoured({ text }: { text: string }) {
  const drawn: ReactNode[] = [];
  let at = 0;
  for (const { from, to, kind } of tokens(text)) {
    if (from > at) drawn.push(<Escaped key={at} text={text.slice(at, from)} />);
    const inside = text.slice(from, to);
    drawn.push(
      <span className={`tok-${kind}`} key={from}>
        {kind === 'string' && <Isolated text={inside} />}
        {/* From the left, so that its opening stays where it is. */}
        {kind === 'comment' && <Isolated text={inside} dir="ltr" />}
        {kind !== 'string' && kind !== 'comment' && <Escaped text={inside} />}
      </span>,
    );
    at = to;
  }
  if (at < text.length) drawn.push(<Escaped key={at} text={text.slice(at)} />);
  return <span dir="ltr">{drawn}</span>;
});

/** Parts of a text, left to right and whole, with each string among them isolated. */
export const DbParts = memo(function DbParts({ whole }: { whole: Part[] }) {
  return (
    <span dir="ltr">
      {whole.map((part, at) =>
        part.string ? (
          // biome-ignore lint/suspicious/noArrayIndexKey: the parts of one text never move.
          <Isolated key={at} text={part.text} />
        ) : (
          // biome-ignore lint/suspicious/noArrayIndexKey: the parts of one text never move.
          <Escaped key={at} text={part.text} />
        ),
      )}
    </span>
  );
});
