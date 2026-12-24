import { memo, type RefObject, useLayoutEffect, useMemo, useRef } from 'react';
import { type Lines, lineAt, lineCount, planLines } from '../format/json.ts';
import type { Entry } from '../state/controller.ts';
import { DbStatement, DbText } from './db-text.tsx';
import { JsonView } from './json-view.tsx';

/** A statement or a sentence draws no more than this. */
const DRAWN = 1_000;

/** Gone with the run's end; the focus, if it had it, stays with the card. */
function Stop({ id, stopping, onStop, card }: StopProps) {
  const button = useRef<HTMLButtonElement>(null);
  useLayoutEffect(() => {
    const element = button.current;
    return () => {
      if (document.activeElement === element) card.current?.focus();
    };
  }, [card]);
  return (
    <button
      ref={button}
      type="button"
      aria-label={`Stop result ${id}`}
      aria-disabled={stopping}
      onClick={() => onStop(id)}
    >
      Stop
    </button>
  );
}

interface Props {
  entry: Entry;
  onStop: (id: number) => void;
}

interface StopProps {
  id: number;
  stopping: boolean;
  onStop: (id: number) => void;
  card: RefObject<HTMLElement | null>;
}

/** The lines of what an entry keeps. While rows arrive only their count changes. */
function useLines({ table, plan, count = 0, end }: Entry): Lines | undefined {
  const ended = end !== undefined;
  const total = ended ? count : Number.POSITIVE_INFINITY;
  const rows = useMemo(() => table && ((at: number) => lineAt(table, at, total)), [table, total]);
  const planned = useMemo(() => plan && planLines(plan), [plan]);
  const spelled = useMemo(() => planned && ((at: number) => planned[at] ?? ''), [planned]);
  if (rows) return { count: lineCount(count, ended), spell: rows };
  return planned && spelled && { count: planned.length, spell: spelled };
}

/** Drawn again only when its entry changes, which keeps its view where it was scrolled to. */
export const Card = memo(function Card({ entry, onStop }: Props) {
  const { id, statement, end, count, stopping = false } = entry;
  const lines = useLines(entry);
  const card = useRef<HTMLElement>(null);
  const mark = end?.mark ?? 'Running';
  return (
    <article ref={card} className="card" tabIndex={-1} aria-label={`Result ${id}, ${mark}`}>
      <pre>
        <DbStatement text={statement} limit={DRAWN} />
      </pre>
      <div role="status">
        <h2>{mark}</h2>
        {!end && stopping && <p>Stopping. Waiting for the answer.</p>}
        {end?.said.map((sentence) => (
          <p key={sentence}>
            <DbText text={sentence} limit={DRAWN} />
          </p>
        ))}
      </div>
      {/* Not in the status, which would read it out each time it grows. */}
      {count !== undefined && (
        <div className="count">
          {count.toLocaleString('en-US')} {count === 1 ? 'row' : 'rows'}
        </div>
      )}
      {lines && <JsonView id={id} {...lines} />}
      {!end && <Stop id={id} stopping={stopping} onStop={onStop} card={card} />}
    </article>
  );
});
