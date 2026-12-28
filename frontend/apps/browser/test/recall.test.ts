/** The arrows' walk through what was run, driven on the editor's state with no document. */
import { undo, history as undoable } from '@codemirror/commands';
import { EditorSelection, EditorState, type TransactionSpec } from '@codemirror/state';
import { EditorView, type KeyBinding, keymap } from '@codemirror/view';
import { describe, expect, it } from 'vitest';
import { recall } from '../src/recall.ts';
import type { History } from '../src/state/history.ts';

/** As many statements as the page lists. */
const many = Array.from({ length: 200 }, (_, at) => `RETURN ${at}`);

/** The editor on a text with the cursor at its end, and what has been run, oldest first. */
function editor(text: string, ...run: string[]) {
  let ran = run;
  const listed = (): History => ({
    entries: ran.map((statement, at) => ({ id: at + 1, statement, mark: 'Complete', at: 0 })),
    dropped: false,
    unlisted: false,
  });
  let state = EditorState.create({
    doc: text,
    selection: { anchor: text.length },
    extensions: [undoable(), recall(listed), EditorState.allowMultipleSelections.of(true)],
  });
  const announced: string[] = [];
  const view = {
    get state() {
      return state;
    },
    composing: false,
    compositionStarted: false,
    lineWrapping: false,
    dispatch(spec: TransactionSpec | ReturnType<EditorState['update']>) {
      const made = 'state' in spec ? spec : state.update(spec);
      for (const effect of made.effects) {
        if (effect.is(EditorView.announce)) announced.push(effect.value);
      }
      state = made.state;
    },
  };
  const bound = state.facet(keymap).flat() as KeyBinding[];
  const press = (key: 'ArrowUp' | 'ArrowDown') =>
    bound.find((each) => each.key === key)?.run?.(view as unknown as EditorView);
  return {
    view,
    announced,
    up: () => press('ArrowUp'),
    down: () => press('ArrowDown'),
    undo: () => undo(view),
    text: () => state.doc.toString(),
    selection: () => [state.selection.main.anchor, state.selection.main.head],
    cursor: () => state.selection.main.head,
    select: (anchor: number, head = anchor) => view.dispatch({ selection: { anchor, head } }),
    type: (insert: string) => view.dispatch({ changes: { from: state.doc.length, insert } }),
    runs: (statement: string) => {
      ran = [...ran, statement];
    },
  };
}

describe('the walk', () => {
  it('goes back and forward, and gives back the draft with its selection', () => {
    const page = editor('draft', 'RETURN 1', 'RETURN 2\nLIMIT 1');
    page.select(1, 3);
    // A selection is the writer's: the usual keys.
    expect(page.up()).toBe(false);
    page.select(2);
    expect(page.up()).toBe(true);
    expect(page.text()).toBe('RETURN 2\nLIMIT 1');
    // The end of the first line, where the same key goes on.
    expect(page.cursor()).toBe('RETURN 2'.length);
    expect(page.up()).toBe(true);
    expect(page.text()).toBe('RETURN 1');
    // At the oldest the key is used up and changes nothing.
    expect(page.up()).toBe(true);
    expect(page.text()).toBe('RETURN 1');
    expect(page.down()).toBe(true);
    expect(page.text()).toBe('RETURN 2\nLIMIT 1');
    // A step forward ends at the end of the text, so the next Down goes on.
    expect(page.cursor()).toBe(page.text().length);
    expect(page.down()).toBe(true);
    expect(page.text()).toBe('draft');
    expect(page.selection()).toEqual([2, 2]);
    expect(page.down()).toBe(false);
    expect(page.announced.at(0)).toContain('2 of 2');
    expect(page.announced.at(-1)).toBe('Your own text again.');
  });

  it('leaves the arrows to the text inside it', () => {
    const page = editor('one\ntwo', 'RETURN 1');
    // On the last of two lines Up moves the cursor.
    expect(page.up()).toBe(false);
    expect(page.text()).toBe('one\ntwo');
    page.select(1);
    expect(page.up()).toBe(true);
    expect(page.text()).toBe('RETURN 1');

    const forward = editor('', 'RETURN 0', 'a\nb');
    forward.up();
    forward.up();
    forward.down();
    forward.select(0);
    expect(forward.down()).toBe(false);
    expect(forward.text()).toBe('a\nb');
  });

  it('takes a run of the same statement once, and the step from what was just run', () => {
    const page = editor('RETURN 2', 'RETURN 1', 'RETURN 1', 'RETURN 2');
    page.up();
    expect(page.text()).toBe('RETURN 1');
    expect(page.announced).toEqual(['Statement 1 of 1 run on this page.']);
    page.down();
    expect(page.text()).toBe('RETURN 2');
  });

  it('does nothing with nothing run, or only what stands there', () => {
    expect(editor('draft').up()).toBe(false);
    expect(editor('RETURN 1', 'RETURN 1').up()).toBe(false);
  });

  it('starts anew after an edit, and after another run', () => {
    const page = editor('draft', 'RETURN 1', 'RETURN 2');
    page.up();
    page.up();
    page.type(' x');
    // The text is now the writer's: nothing is ahead of it.
    expect(page.down()).toBe(false);
    page.select(0);
    page.up();
    expect(page.text()).toBe('RETURN 2');
    page.down();
    expect(page.text()).toBe('RETURN 1 x');

    page.up();
    page.runs('RETURN 3');
    // The walk that was started before the run is not gone on with.
    expect(page.down()).toBe(false);
    page.up();
    expect(page.text()).toBe('RETURN 3');
  });

  it('is one step of undo, however far, also under an edit, and undo ends it', () => {
    const page = editor('', ...many);
    // Typed just before: the walk is not undone together with it.
    page.type('a draft');
    for (let n = 0; n < 150; n++) page.up();
    page.view.dispatch({ changes: { from: 0, insert: 'x' }, userEvent: 'input' });
    expect(page.text()).toBe('xRETURN 50');
    page.undo();
    expect(page.text()).toBe('RETURN 50');
    page.undo();
    expect(page.text()).toBe('a draft');
    expect(page.down()).toBe(false);
    // What was typed before the walk is still there to be undone.
    page.undo();
    expect(page.text()).toBe('');
  });

  it('gives the draft back by Down from the far end of all that the page lists', () => {
    const page = editor('a draft', ...many);
    page.select(2);
    for (let n = 0; n < many.length; n++) page.up();
    expect(page.text()).toBe('RETURN 0');
    page.up();
    expect(page.text()).toBe('RETURN 0');
    for (let n = 0; n < many.length; n++) page.down();
    expect(page.text()).toBe('a draft');
    expect(page.cursor()).toBe(2);
  });

  it('is not begun while text is being composed, or with a second selection', () => {
    for (const composing of ['composing', 'compositionStarted'] as const) {
      const page = editor('draft', 'RETURN 1');
      page.view[composing] = true;
      expect(page.up()).toBe(false);
      expect(page.text()).toBe('draft');
    }
    const page = editor('draft', 'RETURN 1');
    page.view.dispatch({
      selection: EditorSelection.create([EditorSelection.range(0, 2), EditorSelection.cursor(4)]),
    });
    expect(page.up()).toBe(false);
  });
});
