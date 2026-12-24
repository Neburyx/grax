import { StateField, type Text } from '@codemirror/state';
import {
  Decoration,
  type DecorationSet,
  EditorView,
  highlightSpecialChars,
} from '@codemirror/view';
import { type Kind, tokens } from './tokens.ts';

/** The length, in UTF-16 units, above which nothing is coloured. */
export const LIMIT = 100_000;

const mark = (kind: Kind) => Decoration.mark({ class: `tok-${kind}` });
const MARKS = {
  keyword: mark('keyword'),
  /**
   * A string's direction is its own, by its first letter that has one: letters that read from the
   * right move nothing beside it. The editor is told of it below, to move the cursor as it is drawn.
   */
  string: Decoration.mark({ class: 'tok-string', attributes: { dir: 'auto' } }),
  number: mark('number'),
  parameter: mark('parameter'),
};

interface Drawn {
  all: DecorationSet;
  /** Those that are drawn in a direction of their own. */
  strings: DecorationSet;
}

/** The whole text is read at each change: a quote far above the view decides what is in it. */
function colours(doc: Text): Drawn {
  const found = doc.length > LIMIT ? [] : tokens(doc.toString());
  const set = (of: typeof found) =>
    Decoration.set(of.map(({ from, to, kind }) => MARKS[kind].range(from, to)));
  return { all: set(found), strings: set(found.filter(({ kind }) => kind === 'string')) };
}

const field = StateField.define<Drawn>({
  create: ({ doc }) => colours(doc),
  update: (drawn, change) => (change.docChanged ? colours(change.newDoc) : drawn),
  provide: (field) => [
    EditorView.decorations.from(field, ({ all }) => all),
    EditorView.bidiIsolatedRanges.from(field, ({ strings }) => strings),
  ],
});

/**
 * Text typed over a selection that starts in a coloured word is given that colour by the browser, in
 * a style attribute, which the content policy refuses. So the selection goes first, by the editor.
 */
const typedOver = EditorView.domEventHandlers({
  beforeinput: ({ inputType, data }, view) => {
    if (inputType !== 'insertText' || data === null || view.state.selection.main.empty)
      return false;
    view.dispatch(view.state.replaceSelection(data), {
      scrollIntoView: true,
      userEvent: 'input.type',
    });
    return true;
  },
  // What an input method writes cannot be refused: the selection is gone before it writes.
  compositionstart: (_, view) => {
    if (!view.state.selection.main.empty) {
      // As the library names the first change of a composition: a later one is always joined to the
      // change before it in the history, whenever that was.
      view.dispatch(view.state.replaceSelection(''), { userEvent: 'input.type.compose.start' });
    }
    return false;
  },
});

export const highlight = [field, typedOver];

/**
 * What is drawn as its escape: the C0 and C1 controls but tab, `U+00AD`, `U+061C`, `U+200B`,
 * `U+200E`, `U+200F`, `U+2028` to `U+202E`, `U+2066` to `U+2069`, `U+FEFF` and `U+FFF9` to
 * `U+FFFC`. Other characters that cannot be seen are left as they are. The library's own list lacks
 * `U+202A` to `U+202C` and `U+2068`.
 */
export const CONTROLS =
  // biome-ignore lint/suspicious/noControlCharactersInRegex: they are what is looked for.
  /[\0-\x08\x0a-\x1f\x7f-\x9f\xad\u061c\u200b\u200e\u200f\u2028-\u202e\u2066-\u2069\ufeff\ufff9-\ufffc]/g;

/** Draws each as its escape. The text keeps the character. */
export const controls = highlightSpecialChars({
  specialChars: CONTROLS,
  render: (code, description) => {
    const shown = document.createElement('span');
    shown.className = 'cm-specialChar';
    shown.textContent = `\\u${code.toString(16).toUpperCase().padStart(4, '0')}`;
    shown.title = description ?? '';
    shown.setAttribute('aria-label', description ?? '');
    return shown;
  },
});
