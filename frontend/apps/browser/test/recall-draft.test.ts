import { history, undo } from '@codemirror/commands';
import { EditorState, Transaction, type TransactionSpec } from '@codemirror/state';
import { type EditorView, keymap } from '@codemirror/view';
import { describe, expect, it } from 'vitest';
import { recall } from '../src/recall.ts';
import type { History } from '../src/state/history.ts';

/** As many statements as the page lists. */
const listed: History = {
  entries: Array.from({ length: 200 }, (_, id) => ({
    id,
    statement: `RETURN ${id}`,
    mark: 'Complete' as const,
    at: 0,
  })),
  dropped: false,
  unlisted: false,
};

/** An editor with no page: a step of the walk asks nothing of one for a text that does not wrap. */
function editor() {
  const view = {
    state: EditorState.create({ extensions: [history(), recall(() => listed)] }),
    composing: false,
    compositionStarted: false,
    lineWrapping: false,
    dispatch(change: Transaction | TransactionSpec) {
      view.state = (change instanceof Transaction ? change : view.state.update(change)).state;
    },
  };
  const as = view as unknown as EditorView;
  const press = (key: 'ArrowUp' | 'ArrowDown', times = 1) => {
    const binding = view.state
      .facet(keymap)
      .flat()
      .find((each) => each.key === key);
    for (let n = 0; n < times; n++) binding?.run?.(as);
  };
  /** Typed in two goes, so that the draft has a history of its own. */
  const write = (text: string) => {
    view.dispatch({ changes: { from: view.state.doc.length, insert: text }, userEvent: 'input' });
    view.dispatch({ selection: { anchor: view.state.doc.length } });
  };
  return { view, as, press, write, text: () => view.state.doc.toString() };
}

describe('a walk through the statements run', () => {
  it('gives the draft back by Down from the far end', () => {
    const { view, press, write, text } = editor();
    write('a draft');
    view.dispatch({ selection: { anchor: 2 } });
    press('ArrowUp', 200);
    expect(text()).toBe('RETURN 0');
    press('ArrowUp');
    expect(text()).toBe('RETURN 0');
    press('ArrowDown', 200);
    expect(text()).toBe('a draft');
    expect(view.state.selection.main.head).toBe(2);
  });

  it('is one step of undo, however far, also under an edit', () => {
    const { view, as, press, write, text } = editor();
    write('a draft');
    press('ArrowUp', 150);
    view.dispatch({ changes: { from: 0, insert: 'x' }, userEvent: 'input' });
    expect(text()).toBe('xRETURN 50');
    undo(as);
    expect(text()).toBe('RETURN 50');
    undo(as);
    expect(text()).toBe('a draft');
    // What was typed before the walk is still there to be undone.
    undo(as);
    expect(text()).toBe('');
  });
});
