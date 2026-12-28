import {
  useCallback,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from 'react';
import type { EditorHandle } from '../editor.tsx';
import { bounded, unsaid } from '../format/text.ts';
import { get, MAX_ENTRIES, type Query, remove, subscribe } from '../state/saved.ts';
import { ClearData } from './clear-data.tsx';
import { DbColoured, DbText } from './db-text.tsx';
import { IconButton } from './icon.tsx';

/** A listed statement draws no more than this, and a name no more than that. */
const DRAWN = 200;
const NAMED = 100;

const TROUBLE = {
  damaged: 'What is stored here cannot be read as saved statements. It is left as it is.',
  blocked: 'This browser does not let the page store anything: nothing can be saved or listed.',
};

/**
 * The entries newest first, each with a key that stays with it as others come and go: what it holds,
 * and which of those alike it is, counted from the oldest.
 */
export function listed(queries: readonly Query[]): { key: string; query: Query }[] {
  const alike = new Map<string, number>();
  return queries
    .map((query) => {
      const held = JSON.stringify([query.name, query.statement]);
      const nth = alike.get(held) ?? 0;
      alike.set(held, nth + 1);
      return { key: `${nth}${held}`, query };
    })
    .reverse();
}

/** What the Saved drawer holds: the statements kept on this device, the newest first. */
export function SavedPanel({ put }: Pick<EditorHandle, 'put' | 'insert'>) {
  // The third is what a drawing to text reads.
  const { queries, trouble } = useSyncExternalStore(subscribe, get, get);
  const [failed, setFailed] = useState(false);
  const panel = useRef<HTMLDivElement>(null);
  /** Where a button that had the focus went from, with its entry, until the focus is moved. */
  const gone = useRef<{ place: number; kind: string }>(undefined);
  // Stable, so that it is let go of only with its button, whether this tab deleted the entry or
  // another did.
  const leaving = useCallback((button: HTMLButtonElement | null) => {
    return () => {
      if (!button || document.activeElement !== button) return;
      gone.current = { place: Number(button.dataset.place), kind: button.dataset.kind ?? '' };
    };
  }, []);
  const ids = useId();
  // The whole of every entry is read to make its key: once for a list.
  const entries = useMemo(() => listed(queries), [queries]);
  // The same button of the entry now at that place, or of the last one.
  useLayoutEffect(() => {
    const from = gone.current;
    if (!from || !panel.current) return;
    gone.current = undefined;
    const buttons = panel.current.querySelectorAll<HTMLElement>(`[data-kind="${from.kind}"]`);
    const next = buttons[Math.min(from.place, buttons.length - 1)];
    (next ?? panel.current.closest<HTMLElement>('.drawer'))?.focus();
  });
  return (
    <div className="saved" ref={panel}>
      {/* There before it says anything, so that what it comes to say is announced. */}
      <div role="status">
        {trouble && <p>{TROUBLE[trouble]}</p>}
        {failed && <p>Not deleted: the browser did not take the change.</p>}
      </div>
      {!trouble && queries.length === 0 && (
        <p className="drawer-none">Nothing saved yet. Write a statement and choose Save.</p>
      )}
      {queries.length > 0 && (
        <ul aria-label="Saved statements">
          {entries.map(({ key, query }, place) => {
            const { shown, more } = bounded(query.statement, DRAWN);
            const name = `${ids}name${place}`;
            const act = `${ids}delete${place}`;
            return (
              <li key={key}>
                <button
                  ref={leaving}
                  type="button"
                  className="saved-use"
                  data-kind="saved-use"
                  data-place={place}
                  // The second of a pair would be a second step to undo, and would take the focus
                  // from the editor, which the first gave it.
                  onMouseDown={(event) => {
                    if (event.detail > 1) event.preventDefault();
                  }}
                  onClick={({ detail }) => {
                    if (detail <= 1) put(query.statement);
                  }}
                >
                  <span className="saved-title" id={name}>
                    <DbText text={query.name} limit={NAMED} />
                  </span>{' '}
                  <span className="saved-statement">
                    <DbColoured text={shown} />
                  </span>
                  {/* Outside the box that hides what is over its lines. */}
                  {more > 0 && <span className="more">{unsaid(more)}</span>}
                </button>
                <IconButton
                  ref={leaving}
                  icon="trash"
                  label="Delete"
                  className="saved-delete"
                  data-kind="saved-delete"
                  data-place={place}
                  id={act}
                  // Named by this button and by the name as it is drawn, not by a copy of it.
                  aria-labelledby={`${act} ${name}`}
                  // The second click of a pair, and a held key, would delete the next one.
                  onClick={({ detail }) => {
                    if (detail > 1) return;
                    const removed = remove(query) === 'removed';
                    setFailed(!removed);
                    // For a browser that does not focus a clicked button.
                    if (removed) gone.current = { place, kind: 'saved-delete' };
                  }}
                  onKeyDown={(event) => {
                    if (event.repeat && event.key === 'Enter') event.preventDefault();
                  }}
                />
              </li>
            );
          })}
        </ul>
      )}
      {!trouble && (
        <p className="drawer-foot">
          {queries.length} of {MAX_ENTRIES}. Kept on this device, for this address and port, without
          parameter values.
        </p>
      )}
      <ClearData />
    </div>
  );
}
