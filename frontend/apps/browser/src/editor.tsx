import { defaultKeymap, history, historyKeymap, insertNewline } from '@codemirror/commands';
import { EditorState } from '@codemirror/state';
import { drawSelection, EditorView, keymap, lineNumbers, placeholder } from '@codemirror/view';
import { controls, highlight, LIMIT, theme } from '@grax/language';
import { useEffect, useRef } from 'react';

const keys = keymap.of([
  // A line break and no other change: the library's own command would also indent, and take white
  // space from around the cursor, inside a string too.
  { key: 'Enter', run: insertNewline, shift: insertNewline },
  // Kept for running a statement, which this build does not do; the library would insert a line.
  { key: 'Mod-Enter', run: () => true },
  ...historyKeymap,
  ...defaultKeymap,
]);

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
}

/**
 * The editor lives in a shadow root: there its styles are adopted sheets, which the content policy
 * allows, where in the document they would be a `<style>` element, which it refuses.
 */
export function Editor({ onReady, onLong }: Props) {
  const host = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const element = host.current;
    if (!element) return;
    const root = element.shadowRoot ?? element.attachShadow({ mode: 'open' });
    const length = EditorView.updateListener.of(({ docChanged, state }) => {
      if (docChanged) onLong(state.doc.length > LIMIT);
    });
    const state = EditorState.create({ extensions: [extensions, length] });
    const view = new EditorView({ parent: root, root, state });
    onReady(true);
    return () => {
      onReady(false);
      view.destroy();
    };
  }, [onReady, onLong]);
  return <div ref={host} />;
}
