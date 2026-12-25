import { memo, type RefObject, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { LINE, type Lines, lineAt, lineCount, lineShown, planLines } from '../format/json.ts';
import { bounded } from '../format/text.ts';
import type { Controller, Entry } from '../state/controller.ts';
import { CardPin } from './card-pin.tsx';
import { DbStatement, DbText } from './db-text.tsx';
import { Download } from './download.tsx';
import { GraphView, offersGraph } from './graph-view.tsx';
import { JsonView } from './json-view.tsx';
import { boxOf, EndMark } from './mark.tsx';
import { PlanView } from './plan-view.tsx';
import { TableView } from './table-view.tsx';
import { hold, type Tab, type View, Views } from './views.tsx';

/** A statement or a sentence draws no more than this. */
const DRAWN = 1_000;

/** The focus goes to the card after this one, else to the one before it, else to Run. */
function leave(card: HTMLElement) {
  const near = [card.nextElementSibling, card.previousElementSibling];
  const next = near.find((each) => each?.matches('article'));
  ((next ?? document.querySelector('.run')) as HTMLElement | null)?.focus();
}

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
  /** Whether it has the button that turns Read-only on: one value, so that no other card changes. */
  offers: boolean;
  onReadOnly: (readOnly: boolean) => void;
  onStop: (id: number) => void;
  onClose: (id: number) => void;
  onPut: (statement: string) => void;
  controller: Controller;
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
  const rows = useMemo(
    () =>
      table && {
        spell: (at: number) => lineAt(table, at, total),
        draw: (at: number) => lineShown(table, at, total),
      },
    [table, total],
  );
  const planned = useMemo(() => {
    if (!plan) return;
    const lines = planLines(plan);
    const spell = (at: number) => lines[at] ?? '';
    return { count: lines.length, spell, draw: (at: number) => bounded(spell(at), LINE) };
  }, [plan]);
  return rows ? { count: lineCount(count, ended), ...rows } : planned;
}

/**
 * Drawn again only when its entry changes, or whether it offers Read-only does: its view stays where
 * it was scrolled to.
 */
export const Card = memo(function Card(props: Props) {
  const { entry, offers, onReadOnly, onStop, onClose, onPut, controller } = props;
  const { id, statement, readOnly, end, table, plan, count, stopping = false } = entry;
  const lines = useLines(entry);
  const [folded, setFolded] = useState(false);
  /** The tab that was chosen or used, if one was: kept while the result is folded. */
  const [view, setView] = useState<View>();
  const [column, setColumn] = useState(0);
  const card = useRef<HTMLElement>(null);
  const ended = end !== undefined;
  // A running result is not drawn: what it holds is still changing.
  const graph = useMemo(
    () => ended && table !== undefined && offersGraph(table, count ?? 0),
    [ended, table, count],
  );
  // Let go to keep within a bound, it may hold the focus, which would be lost with it.
  useLayoutEffect(() => {
    const element = card.current;
    return () => {
      if (element?.contains(document.activeElement)) leave(element);
    };
  }, []);
  const close = () => {
    if (card.current) leave(card.current);
    onClose(id);
  };
  const mark = end?.mark ?? 'Running';
  const box = end && boxOf(end.mark, end.partial);
  /** The views of what the result holds: none where it holds nothing. */
  const tabs = (lines: Lines): [Tab, ...Tab[]] => {
    const json: Tab = { view: 'json', draw: () => <JsonView id={id} {...lines} /> };
    if (!table) {
      return plan ? [{ view: 'plan', draw: () => <PlanView id={id} plan={plan} /> }, json] : [json];
    }
    const rows: Tab = {
      view: 'table',
      draw: () => (
        <TableView
          id={id}
          table={table}
          count={count ?? 0}
          from={column}
          onFrom={setColumn}
          // A box of a tone other than a finished answer's: there are rows that are not here.
          short={box === 'ok' ? undefined : box}
        />
      ),
    };
    if (!graph) return [rows, json];
    const draw = () => <GraphView id={id} table={table} count={count ?? 0} />;
    return [{ view: 'graph', draw }, rows, json];
  };
  return (
    <article ref={card} className="card" tabIndex={-1} aria-label={`Result ${id}, ${mark}`}>
      <pre>
        <DbStatement text={statement} limit={DRAWN} name={`Statement of result ${id}`} />
      </pre>
      {readOnly && <span className="tag">Read-only</span>}
      <div role="status">
        <h2>
          <EndMark mark={mark} />
        </h2>
        {!end && stopping && <p>Stopping. Waiting for the answer.</p>}
        {end && end.said.length > 0 && (
          <div className={box && `box t-${box}`}>
            {end.said.map((sentence) => (
              <p key={sentence}>
                <DbText text={sentence} limit={DRAWN} />
              </p>
            ))}
          </div>
        )}
      </div>
      {/* Not in the status, which would read it out each time it grows. */}
      {count !== undefined && (
        <div className="count">
          {count.toLocaleString('en-US')} {count === 1 ? 'row' : 'rows'}
        </div>
      )}
      {lines && !folded && (
        <Views
          id={id}
          tabs={tabs(lines)}
          view={view}
          onView={setView}
          onHold={(shown) => setView(hold(shown))}
        />
      )}
      {!end && <Stop id={id} stopping={stopping} onStop={onStop} card={card} />}
      {end && (
        <div className="tools">
          {lines && (
            <button
              type="button"
              aria-label={`${folded ? 'Unfold' : 'Fold'} result ${id}`}
              aria-expanded={!folded}
              onClick={() => setFolded(!folded)}
              // A held key does not fold and unfold in turn.
              onKeyDown={(event) => {
                if (event.repeat && event.key === 'Enter') event.preventDefault();
              }}
            >
              {folded ? 'Unfold' : 'Fold'}
            </button>
          )}
          <button
            type="button"
            aria-label={`Put in editor: result ${id}`}
            // The second of a pair would be a second step to undo, and would take the focus from
            // the editor, which the first gave it.
            onMouseDown={(event) => {
              if (event.detail > 1) event.preventDefault();
            }}
            onClick={({ detail }) => {
              if (detail <= 1) onPut(statement);
            }}
          >
            Put in editor
          </button>
          {/* The second click of a pair would land on the card that has moved up. */}
          <button
            type="button"
            aria-label={`Close result ${id}`}
            onClick={({ detail }) => {
              if (detail <= 1) close();
            }}
          >
            Close
          </button>
          <Download entry={entry} />
          <CardPin entry={entry} controller={controller} />
          {/* It runs nothing. It goes once pressed, and the focus stays with the card: last in the
              row, so that no other button moves to where it was. */}
          {offers && (
            <button
              type="button"
              aria-label={`Turn on Read-only, offered by result ${id}`}
              onClick={() => {
                card.current?.focus();
                onReadOnly(true);
              }}
            >
              Turn on Read-only
            </button>
          )}
        </div>
      )}
    </article>
  );
});
