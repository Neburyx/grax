import {
  acceptCompletion,
  autocompletion,
  type CompletionContext,
  closeCompletion,
  completionStatus,
  selectedCompletion,
} from '@codemirror/autocomplete';
import { type EditorState, type Extension, Prec } from '@codemirror/state';
import { EditorView, keymap } from '@codemirror/view';
import { complete, type Names } from './complete.ts';

/** A word as far as it can be a name: ASCII, as `\w` is without the `u` flag. */
const WORD = /^(?:[A-Za-z_]\w*)?$/;
/** Of a longer name only this much is drawn. */
const DRAWN = 200;

/**
 * What the library asks when the list opens. It then keeps the answer while a word is typed on, so
 * `names` is read at each opening, not at each key.
 */
export const source =
  (names: () => Names) =>
  ({ state, pos }: Pick<CompletionContext, 'state' | 'pos'>) => {
    const found = complete(state.doc.toString(), pos, names());
    if (!found) return null;
    // A name is drawn as text and inserted whole: only what can be written is among them.
    const options = found.options.map((label) =>
      label.length > DRAWN ? { label, displayLabel: `${label.slice(0, DRAWN)}…` } : { label },
    );
    return { from: found.from, to: found.to, options, validFor: WORD };
  };

/** Whether the whole word at the cursor is already this name, so that taking it changes nothing. */
export function written(state: EditorState, name: string): boolean {
  const { head } = state.selection.main;
  // One more than the name each way shows a longer word: no more of a long one is read.
  const reach = name.length + 1;
  const before = /\w*$/.exec(state.sliceDoc(Math.max(0, head - reach), head))?.[0] ?? '';
  const after = /^\w*/.exec(state.sliceDoc(head, head + reach))?.[0] ?? '';
  return before + after === name;
}

/** Whether the list is open, and the arrows are therefore its own. */
export const offering = (state: EditorState): boolean => completionStatus(state) === 'active';

/** Closes the list, and leaves the key to what it does without one. */
function leave(view: EditorView): boolean {
  closeCompletion(view);
  return false;
}

/** The keys that the list's own do not settle. It goes before them. */
function keys(): Extension {
  /** Whether the `Enter` now down took a name: its repeats then break no line. */
  let took = false;
  return [
    Prec.highest(
      EditorView.domEventHandlers({
        keydown: ({ key, repeat }) => {
          if (key !== 'Enter') return false;
          if (!repeat) took = false;
          return took;
        },
      }),
    ),
    Prec.highest(
      keymap.of([
        {
          key: 'Enter',
          run: (view) => {
            const chosen = selectedCompletion(view.state);
            if (chosen && written(view.state, chosen.label)) return leave(view);
            took = acceptCompletion(view);
            return took;
          },
        },
        // A list long enough to scroll would else be the next stop of `Tab`.
        { key: 'Tab', run: leave, shift: leave },
        { key: 'Mod-Enter', run: leave },
      ]),
    ),
  ];
}

/** The list, in the page's colours. A name longer than it is wide is cut short where it is drawn. */
const list = EditorView.theme({
  '.cm-tooltip.cm-tooltip-autocomplete': {
    backgroundColor: 'var(--surface)',
    color: 'var(--text)',
    border: '1px solid var(--control)',
  },
  '.cm-tooltip.cm-tooltip-autocomplete > ul': {
    fontFamily: 'var(--mono)',
    maxWidth: 'min(420px, 90vw)',
  },
  '.cm-tooltip.cm-tooltip-autocomplete > ul > li': { padding: '2px 8px', lineHeight: '18px' },
  // As specific as this, so that the library's own colours for the chosen one do not show.
  '.cm-tooltip.cm-tooltip-autocomplete > ul > li[aria-selected]': {
    background: 'var(--accent)',
    color: 'var(--on-accent)',
  },
});

/**
 * Offers the database's names while a statement is typed. While the list is open `Enter` takes the
 * chosen one, unless it is what is written already, and `Escape` closes it; `Tab` still leaves the
 * editor.
 */
export function completion(names: () => Names): Extension {
  return [keys(), autocompletion({ override: [source(names)], icons: false }), list];
}
