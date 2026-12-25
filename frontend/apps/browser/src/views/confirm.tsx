import { useEffect, useRef } from 'react';
import { PRODUCT } from '../name.ts';
import { holdFocus } from './dialog.tsx';

interface Props {
  /** The statement that waits for an answer: a new object at each press. */
  asked: { statement: string } | undefined;
  /** With the statement to run, or with none. */
  answer: (run: string | undefined) => void;
}

/** Asks before a `PROFILE` is sent, which runs the statement. */
export function ConfirmProfile({ asked, answer }: Props) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    if (asked && !dialog.current?.open) dialog.current?.showModal();
  }, [asked]);
  // Said by the press itself, not by the element's `close`, which comes later: a press that follows
  // at once would be undone by it. Closing gives the focus back to where it was.
  const close = (run: string | undefined) => {
    dialog.current?.close();
    answer(run);
  };
  return (
    <dialog
      ref={dialog}
      aria-labelledby="confirm-title"
      aria-describedby="confirm-said"
      onMouseDown={holdFocus}
      // `Esc`, after which the element closes itself.
      onCancel={() => answer(undefined)}
    >
      <h2 id="confirm-title">Profile runs the statement</h2>
      <p id="confirm-said">
        To measure each step, {PRODUCT} has to run it. Any change it makes is saved. Read-only is
        off.
      </p>
      <div className="actions">
        {/* First, so that it has the focus when the dialog opens. */}
        <button type="button" onClick={() => close(undefined)}>
          Cancel
        </button>
        <button
          type="button"
          className="run"
          // The second click of a pair on what asked may land here: it is no answer.
          onClick={({ detail }) => {
            if (detail <= 1) close(asked?.statement);
          }}
        >
          Run and measure
        </button>
      </div>
    </dialog>
  );
}
