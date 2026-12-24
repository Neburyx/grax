import { useCallback, useLayoutEffect, useRef, useState, useSyncExternalStore } from 'react';
import { Editor } from './editor.tsx';
import { PRODUCT } from './name.ts';
import type { Controller } from './state/controller.ts';
import { profiles } from './state/profile.ts';
import { Card } from './views/card.tsx';
import { ConfirmProfile } from './views/confirm.tsx';
import { Stale } from './views/stale.tsx';
import { ThemeButton } from './views/theme-button.tsx';

/** What the empty page offers: each reads, and needs nothing that a database may not hold. */
const STARTS = [
  'MATCH (n) RETURN n LIMIT 25',
  'MATCH (a)-[r]->(b) RETURN a, r, b LIMIT 25',
  'MATCH (n) RETURN count(*)',
];

/** The page says it is ready while it has an editor. */
function mark(ready: boolean) {
  if (ready) document.documentElement.dataset.ready = 'true';
  else delete document.documentElement.dataset.ready;
}

export function App({ controller }: { controller: Controller }) {
  const [long, setLong] = useState(false);
  /** A statement that waits for the answer to the question of `PROFILE`. */
  const [asked, setAsked] = useState<{ statement: string }>();
  const shown = useSyncExternalStore(controller.subscribe, controller.get);
  // Stable: the editor is made again, and its text lost, when this changes.
  const ask = useCallback(
    (statement: string) => {
      const { full, stale, readOnly } = controller.get();
      if (full || stale) return;
      // Read mode can write nothing, so there is nothing to ask about.
      if (!readOnly && profiles(statement)) setAsked({ statement });
      else controller.run(statement);
    },
    [controller],
  );
  const puts = useRef<(statement: string) => void>(null);
  const put = useCallback((statement: string) => puts.current?.(statement), []);
  const feed = useRef<HTMLElement>(null);
  /** The newest result that has been brought into sight. */
  const seen = useRef(0);
  const newest = shown.entries[0]?.id ?? 0;
  // A new result is at the top, where a reader further down would not know of it. Only a new one:
  // closing the newest moves nothing.
  useLayoutEffect(() => {
    if (newest <= seen.current) return;
    seen.current = newest;
    if (feed.current) feed.current.scrollTop = 0;
  }, [newest]);
  const answer = (statement: string | undefined) => {
    setAsked(undefined);
    if (statement !== undefined) controller.run(statement);
  };
  return (
    <div className="shell">
      <nav className="rail" aria-label="Main">
        <span className="brand">{PRODUCT}</span>
        <ThemeButton />
      </nav>
      <main>
        {shown.stale && <Stale />}
        <section className="top" aria-label="Editor">
          <Editor
            onReady={mark}
            onLong={setLong}
            onRun={ask}
            busy={shown.full}
            stale={shown.stale}
            readOnly={shown.readOnly}
            onReadOnly={controller.setReadOnly}
            limitMs={shown.limitMs}
            onLimit={controller.setLimit}
            puts={puts}
          />
          <p className="notice" id="long" role="status">
            {long ? 'Highlighting is off above 100,000 characters.' : ''}
          </p>
          <p className="notice" role="status">
            {shown.refused}
          </p>
        </section>
        <section ref={feed} className="feed" aria-label="Results">
          <p className="removed" role="status">
            {shown.removed}
          </p>
          {shown.entries.length === 0 && (
            <div className="empty">
              <h1>No results yet</h1>
              <p>Write a statement above and press Run. Or start from one of these:</p>
              <ul>
                {STARTS.map((statement) => (
                  <li key={statement}>
                    <button
                      type="button"
                      // As "Put in editor" does: the second of a pair is not another step to undo.
                      onMouseDown={(event) => {
                        if (event.detail > 1) event.preventDefault();
                      }}
                      onClick={({ detail }) => {
                        if (detail <= 1) put(statement);
                      }}
                    >
                      {statement}
                    </button>
                  </li>
                ))}
              </ul>
            </div>
          )}
          {shown.entries.map((entry) => (
            <Card
              key={entry.id}
              entry={entry}
              offers={entry.end?.suggest === true && !shown.readOnly}
              onReadOnly={controller.setReadOnly}
              onStop={controller.stop}
              onClose={controller.close}
              onPut={put}
            />
          ))}
        </section>
      </main>
      <ConfirmProfile asked={asked} answer={answer} />
    </div>
  );
}
