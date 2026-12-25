import { writable } from '@grax/language';
import {
  type RefCallback,
  useCallback,
  useContext,
  useRef,
  useState,
  useSyncExternalStore,
} from 'react';
import { createPortal } from 'react-dom';
import type { EditorHandle } from '../editor.tsx';
import { COLUMNS, page } from '../format/window.ts';
import { labelSlot } from '../state/label-colours.ts';
import { get, isStale, type Read, reload, subscribe } from '../state/schema.ts';
import { Chip } from './chip.tsx';
import { DbText } from './db-text.tsx';
import { DrawerActions } from './drawer.tsx';

/** A listed name draws no more than this. What a press inserts is the whole of it. */
const DRAWN = 200;

interface ListProps {
  title: string;
  names: readonly string[];
  insert: EditorHandle['insert'];
  /** Each name in its label's colour. */
  coloured?: boolean;
  /** For each button that a new list may take away. */
  leaving: RefCallback<HTMLButtonElement>;
}

/** One kind of name, a page of them at a time: there may be tens of thousands. */
function Names({ title, names, insert, coloured, leaving }: ListProps) {
  const [from, setFrom] = useState(0);
  // A list that got shorter under a later page shows its last one.
  const last = Math.max(0, Math.floor((names.length - 1) / COLUMNS) * COLUMNS);
  const [start, end] = page(Math.min(from, last), names.length);
  const kind = title.toLowerCase();
  const count = (n: number) => n.toLocaleString('en-US');
  return (
    <section>
      <h3>{title}</h3>
      {names.length === 0 && <p className="schema-none">None yet.</p>}
      {names.length > COLUMNS && (
        <div className="schema-pages">
          {/* Not `disabled`, which would drop the focus at an end. */}
          <button
            ref={leaving}
            type="button"
            className="plain"
            aria-label={`Previous ${kind}`}
            aria-disabled={start === 0}
            onClick={() => setFrom(Math.max(0, start - COLUMNS))}
          >
            Previous
          </button>
          <span role="status">
            {count(start + 1)}–{count(end)} of {count(names.length)}
          </span>
          <button
            ref={leaving}
            type="button"
            className="plain"
            aria-label={`Next ${kind}`}
            aria-disabled={end === names.length}
            onClick={() => setFrom(Math.min(last, start + COLUMNS))}
          >
            Next
          </button>
        </div>
      )}
      {names.length > 0 && (
        <ul aria-label={title}>
          {names.slice(start, end).map((name) => (
            <li key={name}>
              {writable(name) ? (
                <Chip
                  ref={leaving}
                  slot={coloured ? labelSlot(name) : undefined}
                  // The second of a pair would write the name twice, and would take the focus from
                  // the editor, which the first gave it.
                  onMouseDown={(event) => {
                    if (event.detail > 1) event.preventDefault();
                  }}
                  onClick={({ detail }) => {
                    if (detail <= 1) insert(name);
                  }}
                >
                  <DbText text={name} limit={DRAWN} />
                </Chip>
              ) : (
                <span className="schema-unwritten">
                  {name.trim() === '' && <span className="more">blank name </span>}
                  <DbText text={name} limit={DRAWN} />
                  <span className="more"> cannot be written in a statement</span>
                </span>
              )}
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

/** What the Schema drawer holds: the names the database has used. */
export function SchemaPanel({ insert }: Pick<EditorHandle, 'put' | 'insert'>) {
  // The third of each is what a drawing to text reads.
  const schema = useSyncExternalStore(subscribe, get, get);
  const stale = useSyncExternalStore(subscribe, isStale, isStale);
  const refresh = useRef<HTMLButtonElement>(null);
  /**
   * Where the last press of Refresh has got to, as far as the names do not show it, and of which
   * schema.
   */
  const [found, setFound] = useState<{ of: Read; said: 'asking' | 'same' | 'still' }>();
  // Forgotten once there is another: the one that it was said of may be there again later.
  if (found && found.of !== schema) setFound(undefined);
  const said = found?.of === schema ? found.said : undefined;
  const press = async () => {
    const before = get().state;
    // Nothing is said while it is asked, so that the same words, said again, are announced.
    const mine = { of: get(), said: 'asking' as const };
    setFound(mine);
    const result = await reload();
    const still = result === 'failed' && before === 'failed';
    const next =
      result === 'same' || still
        ? { of: get(), said: still ? ('still' as const) : ('same' as const) }
        : undefined;
    // Unless a later press, or another schema, has taken its place.
    setFound((now) => (now === mine ? next : now));
  };
  // Stable, so that it is let go of only with its button: one that goes with the focus on it hands
  // the focus to Refresh.
  const leaving = useCallback((button: HTMLButtonElement | null) => {
    return () => {
      if (document.activeElement === button) refresh.current?.focus();
    };
  }, []);
  const actions = useContext(DrawerActions);
  const again = (
    <button
      ref={refresh}
      type="button"
      className="icon-button"
      aria-label="Refresh"
      title="Refresh"
      aria-disabled={stale}
      aria-describedby={stale ? 'stale' : undefined}
      // Once for a press: neither the second click of a pair nor a held key asks again.
      onClick={({ detail }) => {
        if (detail <= 1) void press();
      }}
      onKeyDown={(event) => {
        if (event.repeat && event.key === 'Enter') event.preventDefault();
      }}
    >
      <svg className="i" viewBox="0 0 16 16" aria-hidden="true">
        <path d="M13 8a5 5 0 1 1-1.5-3.6M13 2.5v3h-3" />
      </svg>
    </button>
  );
  return (
    <div className="schema">
      {actions === undefined ? again : actions && createPortal(again, actions)}
      {/* There before it says anything, so that what it comes to say is announced. */}
      <div className="schema-state" role="status">
        {schema.state === 'unread' && <p>The schema has not been read yet.</p>}
        {schema.state === 'failed' && said !== 'asking' && (
          <p>
            {said === 'still'
              ? 'The schema still could not be loaded.'
              : 'The schema could not be loaded.'}
          </p>
        )}
        {said === 'same' && <p>Nothing new since the last read.</p>}
        {/* Also here: in a narrow window the drawer lies over what the page says of it. */}
        {stale && <p>Reload this page to read the schema again.</p>}
      </div>
      {schema.state === 'read' && (
        <>
          <Names title="Labels" names={schema.labels} insert={insert} leaving={leaving} coloured />
          <Names
            title="Relationship types"
            names={schema.relationshipTypes}
            insert={insert}
            leaving={leaving}
          />
          <Names
            title="Property keys"
            names={schema.propertyKeys}
            insert={insert}
            leaving={leaving}
          />
          <p className="drawer-foot">Names stay listed after their last use.</p>
        </>
      )}
    </div>
  );
}
