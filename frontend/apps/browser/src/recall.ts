/**
 * `ArrowUp` on the editor's first line brings back the statement run before, `ArrowDown` on its last
 * comes forward again, as in a shell. It runs nothing and keeps nothing of its own.
 */
import { isolateHistory, undo } from '@codemirror/commands';
import { Annotation, type Extension, Prec, StateEffect, StateField } from '@codemirror/state';
import { EditorView, keymap } from '@codemirror/view';
import { offering } from '@grax/language';
import type { History } from './state/history.ts';

interface Walk {
  /** What can be gone through, oldest first; neighbouring equal statements once. */
  readonly list: readonly string[];
  /** Where in the list the editor's text is from. */
  readonly at: number;
  /** The newest result's number at the start: after another run the walk starts anew. */
  readonly newest: number | undefined;
}

const stepped = Annotation.define<true>();
const walkTo = StateEffect.define<Walk | null>();

const walking = StateField.define<Walk | null>({
  create: () => null,
  update(walk, change) {
    for (const effect of change.effects) if (effect.is(walkTo)) return effect.value;
    // Any other change makes the text the writer's own.
    return change.docChanged && !change.annotation(stepped) ? null : walk;
  },
});

/** Whether the cursor is on the first row as drawn, or with `end` on the last: a row may wrap. */
function atEdge(view: EditorView, end: boolean): boolean {
  const { doc, selection } = view.state;
  const { head, assoc } = selection.main;
  const edge = end ? doc.length : 0;
  const line = doc.lineAt(head).number === doc.lineAt(edge).number;
  if (!line || !view.lineWrapping) return line;
  const here = view.coordsAtPos(head, assoc || 1);
  const there = view.coordsAtPos(edge, end ? -1 : 1);
  if (!here || !there) return line;
  const middle = (there.top + there.bottom) / 2;
  return here.top < middle && here.bottom > middle;
}

/**
 * One step back, or forward; whether the key is thereby used up.
 *
 * However far the walk goes, the undo history holds one step of it: each undoes the one before and
 * is made from the writer's own text, so that no walk pushes that text out of the history, and one
 * undo, also after the recalled text is edited, gives it back.
 */
function step(view: EditorView, history: () => History, back: boolean): boolean {
  const { state } = view;
  const { main } = state.selection;
  if (view.composing || view.compositionStarted || offering(state) || !main.empty) return false;
  const { entries } = history();
  const newest = entries.at(-1)?.id;
  let walk = state.field(walking);
  if (walk && walk.newest !== newest) walk = null;
  if ((!back && !walk) || !atEdge(view, !back)) return false;
  if (!walk) {
    const list = entries
      .map(({ statement }) => statement)
      .filter((statement, n, all) => statement !== all[n - 1]);
    // What was just run is in the editor already: the step is to the one before it.
    if (list.at(-1) === state.doc.toString()) list.pop();
    if (list.length === 0) return false;
    walk = { list, at: list.length, newest };
  }
  const at = walk.at + (back ? -1 : 1);
  // At the oldest nothing happens.
  if (at < 0) return true;
  // Back to the writer's own text and cursor, by taking out the step before this one.
  if (walk.at < walk.list.length) undo(view);
  const recalled = walk.list[at];
  if (recalled === undefined) {
    view.dispatch({ effects: EditorView.announce.of('Your own text again.') });
    return true;
  }
  view.dispatch({
    changes: { from: 0, to: view.state.doc.length, insert: recalled },
    effects: [
      walkTo.of({ ...walk, at }),
      EditorView.announce.of(`Statement ${at + 1} of ${walk.list.length} run on this page.`),
    ],
    // A step of its own for undo.
    annotations: [stepped.of(true), isolateHistory.of('full')],
  });
  // Where the same key goes on at once: after a step back on the first line, else at the end.
  view.dispatch({
    selection: { anchor: back ? view.state.doc.line(1).to : view.state.doc.length },
    scrollIntoView: true,
  });
  return true;
}

/** The two arrows, unmodified, over the usual ones; `history` is read at each press. */
export function recall(history: () => History): Extension {
  return [
    walking,
    Prec.high(
      keymap.of([
        { key: 'ArrowUp', run: (view) => step(view, history, true) },
        { key: 'ArrowDown', run: (view) => step(view, history, false) },
      ]),
    ),
  ];
}
