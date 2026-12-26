import { useSyncExternalStore } from 'react';
import type { EditorHandle } from '../editor.tsx';
import { bounded, statementParts, unsaid } from '../format/text.ts';
import { get, subscribe } from '../state/history.ts';
import { DbParts } from './db-text.tsx';
import { EndMark } from './mark.tsx';

/** A listed statement draws no more than this. */
const DRAWN = 200;

const clock = new Intl.DateTimeFormat('en-GB', {
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
});

/** What the History drawer holds: the statements of this page, the newest first. */
export function HistoryPanel({ put }: Pick<EditorHandle, 'put' | 'insert'>) {
  // The third is what a drawing to text reads.
  const { entries, dropped, unlisted } = useSyncExternalStore(subscribe, get, get);
  return (
    <div className="history">
      {/* There before it says anything, so that what it comes to say is announced. */}
      <div role="status">
        {dropped && (
          <p>
            The oldest statements have been removed: history holds at most 200 statements and 1 MiB
            of text.
          </p>
        )}
        {unlisted && <p>A statement larger than 1 MiB was not listed.</p>}
      </div>
      {entries.length === 0 ? (
        <p>Nothing listed. Statements you run from now on are listed here.</p>
      ) : (
        <>
          <p>Choose a statement to put it in the editor. It is not run.</p>
          <ul aria-label="Statements run on this page">
            {entries.toReversed().map(({ id, statement, mark, at }) => {
              const { shown, more } = bounded(statement, DRAWN);
              const time = new Date(at);
              return (
                <li key={id}>
                  <button
                    type="button"
                    // The second of a pair would be a second step to undo, and would take the focus
                    // from the editor, which the first gave it.
                    onMouseDown={(event) => {
                      if (event.detail > 1) event.preventDefault();
                    }}
                    onClick={({ detail }) => {
                      if (detail <= 1) put(statement);
                    }}
                  >
                    <EndMark mark={mark} />{' '}
                    <time dateTime={time.toISOString()}>{clock.format(time)}</time>{' '}
                    <span className="history-statement">
                      <DbParts whole={statementParts(shown)} />
                    </span>
                    {/* Outside the box that hides what is over its lines. */}
                    {more > 0 && <span className="more">{unsaid(more)}</span>}
                  </button>
                </li>
              );
            })}
          </ul>
        </>
      )}
      <p>Kept until this page is reloaded or closed. Parameter values and results are not kept.</p>
    </div>
  );
}
