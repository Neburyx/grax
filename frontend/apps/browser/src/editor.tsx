import {
  defaultKeymap,
  history,
  historyKeymap,
  insertNewline,
  isolateHistory,
} from '@codemirror/commands';
import { EditorState, Prec } from '@codemirror/state';
import { drawSelection, EditorView, keymap, lineNumbers, placeholder } from '@codemirror/view';
import { controls, highlight, LIMIT, theme } from '@grax/language';
import { type RefObject, useEffect, useRef } from 'react';
import { FULL } from './state/controller.ts';

const keys = keymap.of([
  // A line break and no other change: the library's own command would also indent, and take white
  // space from around the cursor, inside a string too.
  { key: 'Enter', run: insertNewline, shift: insertNewline },
  ...historyKeymap,
  ...defaultKeymap,
]);

/** A held key runs nothing again, and an `Enter` first pressed elsewhere types nothing here. */
function held() {
  // Whether the `Enter` now down was pressed in the editor, not on a dialog that then closed.
  let began = false;
  return Prec.highest(
    EditorView.domEventHandlers({
      keydown: ({ key, repeat, ctrlKey, metaKey }) => {
        if (key !== 'Enter') return false;
        if (!repeat) began = true;
        return repeat && (!began || ctrlKey || metaKey);
      },
      blur: () => {
        began = false;
      },
    }),
  );
}

const extensions = [
  lineNumbers(),
  history(),
  keys,
  highlight,
  controls,
  drawSelection(),
  placeholder('Write a statement'),
  EditorView.contentAttributes.of({ 'aria-label': 'Statement' }),
  theme,
];

interface Props {
  onReady: (ready: boolean) => void;
  /** Whether the text is over the length that is coloured. */
  onLong: (long: boolean) => void;
  /** Asked for with the button or `Mod-Enter`, with the text as it then is. */
  onRun: (statement: string) => void;
  /** Whether every place for a run is taken: then neither runs another. */
  busy: boolean;
  /** Whether nothing more is sent until the page is loaded again. */
  stale: boolean;
  /** Whether the next run is sent in read mode. */
  readOnly: boolean;
  onReadOnly: (readOnly: boolean) => void;
  /** Holds, while there is an editor, what puts a statement in the place of its text. */
  puts: RefObject<((statement: string) => void) | null>;
}

/**
 * The editor lives in a shadow root: there its styles are adopted sheets, which the content policy
 * allows, where in the document they would be a `<style>` element, which it refuses.
 */
export function Editor({ onReady, onLong, onRun, busy, stale, readOnly, onReadOnly, puts }: Props) {
  const host = useRef<HTMLDivElement>(null);
  const editor = useRef<EditorView>(null);
  const run = () => {
    if (editor.current) onRun(editor.current.state.doc.toString());
  };
  useEffect(() => {
    const element = host.current;
    if (!element) return;
    const root = element.shadowRoot ?? element.attachShadow({ mode: 'open' });
    const length = EditorView.updateListener.of(({ docChanged, state }) => {
      if (docChanged) onLong(state.doc.length > LIMIT);
    });
    const send = Prec.high(
      keymap.of([
        {
          key: 'Mod-Enter',
          run: ({ state }) => {
            onRun(state.doc.toString());
            return true;
          },
        },
      ]),
    );
    const state = EditorState.create({ extensions: [held(), extensions, send, length] });
    const view = new EditorView({ parent: root, root, state });
    editor.current = view;
    puts.current = (statement) => {
      view.dispatch({
        changes: { from: 0, to: view.state.doc.length, insert: statement },
        selection: { anchor: statement.length },
        scrollIntoView: true,
        // A step of its own: undoing it gives back the text that was there, all of it.
        annotations: isolateHistory.of('full'),
      });
      view.focus();
    };
    onReady(true);
    return () => {
      editor.current = null;
      puts.current = null;
      onReady(false);
      view.destroy();
    };
  }, [onReady, onLong, onRun, puts]);
  return (
    <>
      <div ref={host} />
      {/* There before it says anything, so that what it comes to say is announced. */}
      <p className="notice lock" role="status">
        {readOnly ? 'Read-only: the server refuses any change.' : ''}
      </p>
      <div className="actions">
        {/* Never `disabled`, which would take the focus from a button that has it. */}
        <button
          type="button"
          className="run"
          aria-disabled={busy || stale}
          // Of the two reasons it takes no press, the one that no waiting ends.
          aria-describedby={stale ? 'stale' : busy ? 'busy' : undefined}
          // The second click of a pair, and a held key, are not another wish to run.
          onClick={({ detail }) => {
            if (detail <= 1) run();
          }}
          onKeyDown={(event) => {
            if (event.repeat && event.key === 'Enter') event.preventDefault();
          }}
        >
          Run
        </button>
        <button
          type="button"
          className="switch"
          role="switch"
          aria-checked={readOnly}
          onClick={() => onReadOnly(!readOnly)}
          // A held key does not turn it on and off in turn.
          onKeyDown={(event) => {
            if (event.repeat && event.key === 'Enter') event.preventDefault();
          }}
        >
          <i />
          Read-only
        </button>
        <p id="busy" role="status">
          {busy && !stale ? FULL : ''}
        </p>
      </div>
    </>
  );
}
