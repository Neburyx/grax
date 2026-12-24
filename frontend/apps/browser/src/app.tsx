import { useCallback, useRef, useState, useSyncExternalStore } from 'react';
import { Editor } from './editor.tsx';
import { PRODUCT } from './name.ts';
import type { Controller } from './state/controller.ts';
import { profiles } from './state/profile.ts';
import { Card } from './views/card.tsx';
import { ConfirmProfile } from './views/confirm.tsx';
import { Stale } from './views/stale.tsx';
import { ThemeButton } from './views/theme-button.tsx';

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
        <section className="feed" aria-label="Results">
          {shown.entries.length === 0 && (
            <div className="empty">
              <h1>No results yet</h1>
              <p>Write a statement above and press Run.</p>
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
          <p className="removed" role="status">
            {shown.removed}
          </p>
        </section>
      </main>
      <ConfirmProfile asked={asked} answer={answer} />
    </div>
  );
}
