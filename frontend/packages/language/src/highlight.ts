import { StateField, type Text } from '@codemirror/state';
import {
  Decoration,
  type DecorationSet,
  Direction,
  EditorView,
  highlightSpecialChars,
} from '@codemirror/view';
import { type Kind, LIMIT, tokens } from './tokens.ts';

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
  /** Apart like a string, but from the left, so that its opening stays where it is. */
  comment: Decoration.mark({
    class: 'tok-comment',
    attributes: { dir: 'ltr' },
    bidiIsolate: Direction.LTR,
  }),
};

interface Drawn {
  /** All but the strings and comments. */
  words: DecorationSet;
  /**
   * Drawn in a direction of their own, and each in one piece round what is set inside it, a
   * control's escape among them: a piece that began after one would take its direction from there.
   */
  strings: DecorationSet;
}

const APART: Kind[] = ['string', 'comment'];

/** The whole text is read at each change: a quote far above the view decides what is in it. */
function colours(doc: Text): Drawn {
  const found = doc.length > LIMIT ? [] : tokens(doc.toString());
  const set = (of: typeof found) =>
    Decoration.set(of.map(({ from, to, kind }) => MARKS[kind].range(from, to)));
  return {
    words: set(found.filter(({ kind }) => !APART.includes(kind))),
    strings: set(found.filter(({ kind }) => APART.includes(kind))),
  };
}

const field = StateField.define<Drawn>({
  create: ({ doc }) => colours(doc),
  update: (drawn, change) => (change.docChanged ? colours(change.newDoc) : drawn),
  provide: (field) => [
    EditorView.decorations.from(field, ({ words }) => words),
    EditorView.outerDecorations.from(field, ({ strings }) => strings),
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
 * What is drawn as its escape: the C0 and C1 controls but tab, what reorders or breaks a line, and
 * what would draw as nothing or as a blank and is seldom meant: `U+00AD`, `U+061C`, the Hangul
 * fillers `U+115F`, `U+1160`, `U+3164` and `U+FFA0`, `U+17B4`, `U+17B5`, `U+180E`, `U+200B`,
 * `U+200E`, `U+200F`, `U+2028` to `U+202E`, `U+2060` to `U+206F`, `U+FEFF` and `U+FFF0` to `U+FFFC`.
 *
 * Other characters that cannot be seen are left as they are: the joiners `U+200C` and `U+200D`, the
 * variation selectors and `U+034F`, which text and emoji are written with, and those above
 * `U+FFFF`, tags among them. The library's own list lacks `U+202A` to `U+202C` and `U+2068`.
 */
export const CONTROLS =
  // biome-ignore lint/suspicious/noControlCharactersInRegex: they are what is looked for.
  /[\0-\x08\x0a-\x1f\x7f-\x9f\xad\u061c\u115f\u1160\u17b4\u17b5\u180e\u200b\u200e\u200f\u2028-\u202e\u2060-\u206f\u3164\ufeff\uffa0\ufff0-\ufffc]/g;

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
