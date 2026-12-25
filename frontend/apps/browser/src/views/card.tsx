import { memo, type RefObject, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { LINE, type Lines, lineAt, lineCount, lineShown, planLines } from '../format/json.ts';
import { bounded } from '../format/text.ts';
import { counted, NONE, took } from '../format/words.ts';
import type { Controller, Entry } from '../state/controller.ts';
import { CardPin } from './card-pin.tsx';
import { DbStatement, DbText } from './db-text.tsx';
import { Download } from './download.tsx';
import { GraphView, offersGraph } from './graph-view.tsx';
import { Icon, IconButton } from './icon.tsx';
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

/** A run shorter than this is over before its Stop can be aimed at. */
const SEEN_MS = 200;
/** For this long after Stop has gone, the buttons that take its place take no press. */
const SETTLE_MS = 600;

/**
 * Whether Stop has just given way to the buttons of an ended result: a press meant for it, by a
 * pointer or a key, would else fold or close the result.
 */
function useSettling(running: boolean, tookMs = 0): boolean {
  const [was, setWas] = useState(running);
  const [settling, setSettling] = useState(false);
  // Set while drawing, so that no button can be pressed before it is known.
  if (was !== running) {
    setWas(running);
    if (!running && tookMs >= SEEN_MS) setSettling(true);
  }
  useEffect(() => {
    if (!settling) return;
    const timer = setTimeout(() => setSettling(false), SETTLE_MS);
    return () => clearTimeout(timer);
  }, [settling]);
  return settling;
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
      className="btn danger"
      aria-label={`Stop result ${id}`}
      aria-disabled={stopping}
      onClick={() => onStop(id)}
    >
      <Icon name="stop" />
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

const TIMED = 'Time from sending to the last of the answer';

/** The time a running result has taken so far. It alone is drawn again for it. */
function Ticking({ from }: { from: number }) {
  const [now, setNow] = useState(() => performance.now());
  useEffect(() => {
    const timer = setInterval(() => setNow(performance.now()), 100);
    return () => clearInterval(timer);
  }, []);
  return took(Math.max(0, now - from));
}

/** How many rows, and the time they took. */
function Summary({ entry }: { entry: Entry }) {
  const { end, count, sentAt, tookMs } = entry;
  const rows = counted(end?.mark ?? 'Running', count, end?.said[0]);
  const timed = end ? tookMs !== undefined : sentAt !== undefined;
  return (
    <span>
      {rows && <span className="count">{rows}</span>}
      {rows && timed && ' · '}
      {timed && (
        <span className="took" title={TIMED}>
          {end ? took(tookMs ?? 0) : <Ticking from={sentAt ?? 0} />}
        </span>
      )}
    </span>
  );
}

/** A sentence of a notice, with the server's code at its end set apart. */
function Sentence({ text }: { text: string }) {
  const [, said, code] = /^([\s\S]*) (\([A-Z_]+\))$/.exec(text) ?? [];
  if (said === undefined) return <DbText text={text} limit={DRAWN} />;
  return (
    <>
      <DbText text={said} limit={DRAWN} /> <code>{code}</code>
    </>
  );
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
  const settling = useSettling(!ended, entry.tookMs);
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
    const head = (
      <>
        <DbStatement text={statement} limit={DRAWN} name={`Statement of result ${id}`} />
        <EndMark mark={mark} />
        <Summary entry={entry} />
      </>
    );
    const draw = () => <GraphView id={id} table={table} count={count ?? 0} head={head} />;
    return [{ view: 'graph', draw }, rows, json];
  };
  const said = end?.said ?? [];
  // An answer with nothing to show says so where the view would be.
  const empty = !box && !lines && said[0] === NONE;
  return (
    <article ref={card} className="card" tabIndex={-1} aria-label={`Result ${id}, ${mark}`}>
      <header
        className="head"
        // Said of the buttons in it too, which so are known to take no press.
        aria-disabled={settling || undefined}
        onClickCapture={(event) => {
          if (settling) event.stopPropagation();
        }}
      >
        <DbStatement text={statement} limit={DRAWN} name={`Statement of result ${id}`} />
        {!end && <Stop id={id} stopping={stopping} onStop={onStop} card={card} />}
        {end && (
          <>
            <Download entry={entry} />
            <IconButton
              icon="edit"
              label={`Put in editor: result ${id}`}
              tip="Put statement in the editor"
              // The second of a pair would be a second step to undo, and would take the focus from
              // the editor, which the first gave it.
              onMouseDown={(event) => {
                if (event.detail > 1) event.preventDefault();
              }}
              onClick={({ detail }) => {
                if (detail <= 1) onPut(statement);
              }}
            />
            <CardPin entry={entry} controller={controller} />
            {lines && (
              <IconButton
                icon={folded ? 'down' : 'up'}
                label={`${folded ? 'Unfold' : 'Fold'} result ${id}`}
                tip={folded ? 'Unfold' : 'Fold'}
                aria-expanded={!folded}
                onClick={() => setFolded(!folded)}
                // A held key does not fold and unfold in turn.
                onKeyDown={(event) => {
                  if (event.repeat && event.key === 'Enter') event.preventDefault();
                }}
              />
            )}
            {/* The second click of a pair would land on the card that has moved up. */}
            <IconButton
              icon="close"
              label={`Close result ${id}`}
              tip="Close"
              onClick={({ detail }) => {
                if (detail <= 1) close();
              }}
            />
          </>
        )}
      </header>
      <div className="said" role="status">
        <h2>
          <EndMark mark={mark} />
        </h2>
        {!end && stopping && <p className="plain">Stopping. Waiting for the answer.</p>}
        {said.length > 0 && (
          <div className={box ? `box t-${box}` : empty ? 'blank' : 'plain'}>
            {empty && <b>{mark === 'Saved' ? 'The write was saved' : 'No rows'}</b>}
            {said.map((sentence, at) => (
              <p key={sentence} className={box && at === 0 ? 'title' : undefined}>
                <Sentence text={sentence} />
              </p>
            ))}
          </div>
        )}
      </div>
      {/* Not in the status, which would read it out each time it grows. */}
      <div className="meta">
        <Summary entry={entry} />
        {readOnly && (
          <span className="rotag">
            <Icon name="lock" />
            Read-only
          </span>
        )}
      </div>
      {/* It runs nothing. It goes once pressed, and the focus stays with the card. */}
      {end && offers && (
        <div className="offer t-warn">
          <button
            type="button"
            className="btn"
            aria-label={`Turn on Read-only, offered by result ${id}`}
            onClick={() => {
              card.current?.focus();
              onReadOnly(true);
            }}
          >
            <Icon name="lock" />
            Turn on Read-only
          </button>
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
    </article>
  );
});
