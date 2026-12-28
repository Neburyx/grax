import {
  type ComponentType,
  type MouseEvent,
  memo,
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from 'react';
import { Editor, type EditorHandle } from './editor.tsx';
import { PRODUCT } from './name.ts';
import { type Controller, press } from './state/controller.ts';
import type { Prefix } from './state/explain.ts';
import { subscribe as onRows, type Row, read, get as rowsNow } from './state/params.ts';
import { subscribe as onSchema, get as schemaNow } from './state/schema.ts';
import { Admin, type AdminPage } from './views/admin.tsx';
import { Card } from './views/card.tsx';
import { ConfirmProfile } from './views/confirm.tsx';
import { DbColoured } from './views/db-text.tsx';
import { DownloadDialog } from './views/download.tsx';
import { Drawer } from './views/drawer.tsx';
import { resume as resumeDrawings } from './views/graph-live.ts';
import { stopLayout } from './views/graph-view.tsx';
import { HistoryPanel } from './views/history-panel.tsx';
import { Icon, type IconName } from './views/icon.tsx';
import { SavedPanel } from './views/saved-panel.tsx';
import { SchemaPanel } from './views/schema-panel.tsx';
import { Stale } from './views/stale.tsx';
import { ThemeButton } from './views/theme-button.tsx';

/** The maker's mark at the head of the rail: a file of the page's own. */
const MARK = new URL('./assets/neburyx-icon.svg', import.meta.url).href;

/** What the empty page offers: each reads, and needs nothing that a database may not hold. */
const STARTS = [
  { title: 'List some nodes', statement: 'MATCH (n) RETURN n LIMIT 25' },
  { title: 'See part of the graph', statement: 'MATCH (a)-[r]->(b) RETURN a, r, b LIMIT 25' },
  { title: 'Count the nodes', statement: 'MATCH (n) RETURN count(*)' },
];

/**
 * The drawers of the rail, each with its button's picture. A panel is drawn again for what it reads
 * itself, not at each frame of a run.
 */
const PANELS: { title: string; Panel: ComponentType<EditorHandle>; icon: IconName }[] = [
  { title: 'Schema', Panel: memo(SchemaPanel), icon: 'schema' },
  { title: 'Saved', Panel: memo(SavedPanel), icon: 'saved' },
  { title: 'History', Panel: memo(HistoryPanel), icon: 'history' },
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

/** A window in which a drawer lies over the page, as the style sheet has it. */
const NARROW = '(max-width: 1000px)';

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
  /** Whether the admin pages are over the console, which stays as it is; and which of them. */
  const [admin, setAdmin] = useState(false);
  const [adminPage, setAdminPage] = useState<AdminPage>('overview');
  const closeDrawer = () => {
    document.getElementById(`rail-${panel}`)?.focus();
    setPanel(undefined);
  };
  /** A press that waits for the answer to the question of `PROFILE`. */
  const [asked, setAsked] = useState<ReturnType<typeof press>['asked']>();
  /** The last press: why it sent nothing, where its parameters are the reason, and their rows. */
  const [last, setLast] = useState<{ said: string; rows: readonly Row[] }>();
  // What it says of them, by row number, holds only for the rows it read. Nor is an older refusal
  // said once they are changed: nothing is, until the next press.
  const unchanged = useSyncExternalStore(
    onRows,
    () => !last || last.rows === rowsNow(),
    () => true,
  );
  // The third of each is what a drawing to text reads.
  const shown = useSyncExternalStore(controller.subscribe, controller.get, controller.get);
  const schema = useSyncExternalStore(onSchema, schemaNow, schemaNow);
  // Stable: the editor is made again, and its text lost, when this changes.
  const ask = useCallback(
    (statement: string, prefix?: Prefix) => {
      const pressed = press(controller, statement, read, prefix);
      setLast({ said: pressed.problem ?? '', rows: rowsNow() });
      if (pressed.asked) setAsked(pressed.asked);
    },
    [controller],
  );
  const handle = useRef<EditorHandle>(null);
  const put = useCallback((statement: string) => handle.current?.put(statement), []);
  const main = useRef<HTMLElement>(null);
  // In a narrow window a drawer lies over the editor and what is beside it: it closes when the focus
  // goes there, and also when the window becomes narrow, or is zoomed, with the focus there.
  const uncover = useCallback(() => {
    if (matchMedia(NARROW).matches) setPanel(undefined);
  }, []);
  useEffect(() => {
    const narrow = matchMedia(NARROW);
    const changed = () => {
      if (main.current?.contains(document.activeElement)) uncover();
    };
    narrow.addEventListener('change', changed);
    return () => narrow.removeEventListener('change', changed);
  }, [uncover]);
  /** Whether a press in a drawer has just shut it: further clicks of it would land beneath. */
  const lifted = useRef(false);
  // The same for as long as the page is, so that a panel is not drawn again for it.
  const fromDrawer = useMemo<EditorHandle>(() => {
    // Not every browser focuses a clicked button, so a press that writes shuts the drawer itself.
    const written = () => {
      if (!matchMedia(NARROW).matches) return;
      lifted.current = true;
      setPanel(undefined);
    };
    return {
      put(statement) {
        put(statement);
        written();
      },
      insert(text) {
        handle.current?.insert(text);
        written();
      },
    };
  }, [put]);
  /** Takes the second and later clicks of that press, until the first click of another. */
  const rest = (event: MouseEvent) => {
    if (!lifted.current) return;
    if (event.detail > 1) {
      event.preventDefault();
      event.stopPropagation();
    } else if (event.type === 'mousedown') lifted.current = false;
  };
  const feed = useRef<HTMLElement>(null);
  /** The newest result that has been brought into sight. */
  const seen = useRef(0);
  const { newest, at } = newestOf(shown.entries);
  // A new result may be where a reader further down would not know of it. Only a new one: closing
  // the newest moves nothing.
  useLayoutEffect(() => {
    if (newest <= seen.current) return;
    seen.current = newest;
    // A drawing's layout does not go on beside a new run.
    stopLayout();
    if (feed.current) bring(feed.current, at);
  }, [newest, at]);
  /** The newest result, once its run has ended: what it stopped is drawn then. */
  const over = shown.entries[at]?.end ? newest : 0;
  useEffect(() => {
    if (over) resumeDrawings();
  }, [over]);
  const answer = (statement: string | undefined) => {
    setAsked(undefined);
    if (statement !== undefined) asked?.run();
  };
  return (
    <div className="shell">
      <nav className="rail" aria-label="Main">
        <div className="rail-top">
          <img className="brand" src={MARK} alt={PRODUCT} width="28" height="28" />
          {PANELS.map(({ title, icon }) => (
            <button
              key={title}
              id={`rail-${title}`}
              type="button"
              aria-expanded={title === panel}
              aria-controls={title === panel ? 'drawer' : undefined}
              // Neither the second click of a pair nor a held key shuts what was just opened.
              onClick={({ detail }) => {
                if (detail > 1) return;
                setAdmin(false);
                setPanel(title === panel ? undefined : title);
              }}
              onKeyDown={(event) => {
                if (event.repeat && event.key === 'Enter') event.preventDefault();
              }}
            >
              <Icon name={icon} />
              {title}
            </button>
          ))}
        </div>
        <div className="rail-foot">
          <button
            type="button"
            aria-current={admin ? 'page' : undefined}
            onClick={() => {
              // Its navigation takes the drawer's place.
              setPanel(undefined);
              setAdmin(true);
            }}
          >
            <Icon name="admin" />
            Admin
          </button>
          <ThemeButton />
        </div>
      </nav>
      {open && (
        <Drawer title={open.title} onClose={closeDrawer}>
          <open.Panel {...fromDrawer} />
        </Drawer>
      )}
      <main
        ref={main}
        className={admin ? 'away' : undefined}
        inert={admin}
        onFocus={uncover}
        onMouseDownCapture={rest}
        onClickCapture={rest}
      >
        {/* Said once: by the admin page while that is what is seen. */}
        {shown.stale && !admin && <Stale />}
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
            {unchanged ? last?.said || shown.refused : ''}
          </p>
          <p className="notice" role="status">
            {schema.state === 'failed' ? 'The schema could not be loaded. Completion is off.' : ''}
          </p>
        </section>
        <section ref={feed} className="feed" aria-label="Results">
          {/* The band is inside, so that there is none while nothing is said. */}
          <p className="removed" role="status">
            {shown.removed && <span>{shown.removed}</span>}
          </p>
          {shown.entries.length === 0 && (
            <div className="empty">
              <h1>No results yet</h1>
              <p>Write a statement and run it, or start from one of these.</p>
              <ul>
                {STARTS.map(({ title, statement }) => (
                  <li key={statement}>
                    <button
                      type="button"
                      className="start"
                      // As "Put in editor" does: the second of a pair is not another step to undo.
                      onMouseDown={(event) => {
                        if (event.detail > 1) event.preventDefault();
                      }}
                      onClick={({ detail }) => {
                        if (detail <= 1) put(statement);
                      }}
                    >
                      <b>{title}</b>
                      <span className="example">
                        <DbColoured text={statement} />
                      </span>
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
      {admin && <Admin page={adminPage} onPage={setAdminPage} stale={shown.stale} />}
      {/* Outside the cards: a dialog opened from one stays when that result is let go. */}
      <DownloadDialog />
      <ConfirmProfile asked={asked} answer={answer} />
    </div>
  );
}
