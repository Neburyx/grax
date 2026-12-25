import { useCallback, useLayoutEffect, useRef, useState, useSyncExternalStore } from 'react';
import { Editor, type EditorHandle } from './editor.tsx';
import { PRODUCT } from './name.ts';
import { type Controller, press } from './state/controller.ts';
import { read } from './state/params.ts';
import { get as schemaNow, subscribe as onSchema } from './state/schema.ts';
import { Card } from './views/card.tsx';
import { ConfirmProfile } from './views/confirm.tsx';
import { DownloadDialog } from './views/download.tsx';
import { Drawer } from './views/drawer.tsx';
import { HistoryPanel } from './views/history-panel.tsx';
import { SavedPanel } from './views/saved-panel.tsx';
import { SchemaPanel } from './views/schema-panel.tsx';
import { Stale } from './views/stale.tsx';
import { ThemeButton } from './views/theme-button.tsx';

/** What the empty page offers: each reads, and needs nothing that a database may not hold. */
const STARTS = [
  'MATCH (n) RETURN n LIMIT 25',
  'MATCH (a)-[r]->(b) RETURN a, r, b LIMIT 25',
  'MATCH (n) RETURN count(*)',
];

/** The drawers of the rail, each with its button's picture, as strokes of the text's colour. */
const PANELS = [
  {
    title: 'Schema',
    Panel: SchemaPanel,
    icon: 'M6 2h4v4H6zM2 10h4v4H2zM10 10h4v4h-4zM8 6v2M4 10V8h8v2',
  },
  { title: 'History', Panel: HistoryPanel, icon: 'M8 2a6 6 0 1 0 0 12A6 6 0 0 0 8 2M8 5v3l2 2' },
  { title: 'Saved', Panel: SavedPanel, icon: 'M4 2h8v12l-4-3-4 3z' },
];

/**
 * The number of the newest result and its place in the feed. Numbers only rise, and the newest need
 * not be the first.
 */
export function newestOf(entries: readonly { id: number }[]) {
  const newest = entries.reduce((most, { id }) => Math.max(most, id), 0);
  return { newest, at: entries.findIndex(({ id }) => id === newest) };
}

/**
 * Brings the card at this place in the feed into sight. The first is at the top, with what is said
 * above it.
 */
export function bring(feed: Pick<HTMLElement, 'scrollTop' | 'querySelectorAll'>, at: number) {
  if (at === 0) feed.scrollTop = 0;
  else feed.querySelectorAll('article')[at]?.scrollIntoView({ block: 'start' });
}

/** The page says it is ready while it has an editor. */
function mark(ready: boolean) {
  if (ready) document.documentElement.dataset.ready = 'true';
  else delete document.documentElement.dataset.ready;
}

export function App({ controller }: { controller: Controller }) {
  const [long, setLong] = useState(false);
  /** The title of the open drawer. None is open at load. */
  const [panel, setPanel] = useState<string>();
  const open = PANELS.find(({ title }) => title === panel);
  const closeDrawer = () => {
    document.getElementById(`rail-${panel}`)?.focus();
    setPanel(undefined);
  };
  /** A press that waits for the answer to the question of `PROFILE`. */
  const [asked, setAsked] = useState<ReturnType<typeof press>['asked']>();
  /** Why the last press sent nothing, where its parameters are the reason. */
  const [problem, setProblem] = useState('');
  // The third of each is what a drawing to text reads.
  const shown = useSyncExternalStore(controller.subscribe, controller.get, controller.get);
  const schema = useSyncExternalStore(onSchema, schemaNow, schemaNow);
  // Stable: the editor is made again, and its text lost, when this changes.
  const ask = useCallback(
    (statement: string) => {
      const pressed = press(controller, statement, read);
      setProblem(pressed.problem ?? '');
      if (pressed.asked) setAsked(pressed.asked);
    },
    [controller],
  );
  const handle = useRef<EditorHandle>(null);
  const put = useCallback((statement: string) => handle.current?.put(statement), []);
  const insert = useCallback((text: string) => handle.current?.insert(text), []);
  const feed = useRef<HTMLElement>(null);
  /** The newest result that has been brought into sight. */
  const seen = useRef(0);
  const { newest, at } = newestOf(shown.entries);
  // A new result may be where a reader further down would not know of it. Only a new one: closing
  // the newest moves nothing.
  useLayoutEffect(() => {
    if (newest <= seen.current) return;
    seen.current = newest;
    if (feed.current) bring(feed.current, at);
  }, [newest, at]);
  const answer = (statement: string | undefined) => {
    setAsked(undefined);
    if (statement !== undefined) asked?.run();
  };
  return (
    <div className="shell">
      <nav className="rail" aria-label="Main">
        <div className="rail-top">
          <span className="brand">{PRODUCT}</span>
          {PANELS.map(({ title, icon }) => (
            <button
              key={title}
              id={`rail-${title}`}
              type="button"
              aria-expanded={title === panel}
              aria-controls={title === panel ? 'drawer' : undefined}
              // Neither the second click of a pair nor a held key shuts what was just opened.
              onClick={({ detail }) => {
                if (detail <= 1) setPanel(title === panel ? undefined : title);
              }}
              onKeyDown={(event) => {
                if (event.repeat && event.key === 'Enter') event.preventDefault();
              }}
            >
              <svg viewBox="0 0 16 16" aria-hidden="true">
                <path d={icon} />
              </svg>
              {title}
            </button>
          ))}
        </div>
        <ThemeButton />
      </nav>
      {open && (
        <Drawer title={open.title} onClose={closeDrawer}>
          <open.Panel put={put} insert={insert} />
        </Drawer>
      )}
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
            handle={handle}
          />
          <p className="notice" id="long" role="status">
            {long ? 'Highlighting and completion are off above 100,000 characters.' : ''}
          </p>
          <p className="notice" role="status">
            {problem || shown.refused}
          </p>
          <p className="notice" role="status">
            {schema.state === 'failed' ? 'The schema could not be loaded. Completion is off.' : ''}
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
              controller={controller}
            />
          ))}
        </section>
      </main>
      {/* Outside the cards: a dialog opened from one stays when that result is let go. */}
      <DownloadDialog />
      <ConfirmProfile asked={asked} answer={answer} />
    </div>
  );
}
