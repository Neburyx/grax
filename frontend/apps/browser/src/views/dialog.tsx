import { type MouseEvent, type ReactNode, useEffect, useId, useRef } from 'react';

interface Props {
  open: boolean;
  title: string;
  /** Asked for by `Esc`; a button of the dialog says so itself, by ending `open`. */
  onClose: () => void;
  /** What the dialog says, which is read out with its name. */
  said: ReactNode;
  /** Its controls. */
  children: ReactNode;
}

/**
 * The second press of a double click on what opened a dialog lands in the dialog, and would take the
 * focus from where it starts. Not in a field, where it selects a word.
 */
export function holdFocus(event: MouseEvent) {
  if (event.detail > 1 && !(event.target instanceof HTMLInputElement)) event.preventDefault();
}

/** A modal dialog. Closing it gives the focus back to where it was. */
export function Dialog({ open, title, onClose, said, children }: Props) {
  const dialog = useRef<HTMLDialogElement>(null);
  const heading = useId();
  const describes = useId();
  useEffect(() => {
    if (open && !dialog.current?.open) dialog.current?.showModal();
    else if (!open) dialog.current?.close();
  }, [open]);
  return (
    <dialog
      ref={dialog}
      aria-labelledby={heading}
      aria-describedby={describes}
      onMouseDown={holdFocus}
      // `Esc`, after which the element closes itself.
      onCancel={onClose}
      // A browser may close it with no `cancel`. The event comes late: it says nothing of a dialog
      // that has been opened again.
      onClose={() => {
        if (open && !dialog.current?.open) onClose();
      }}
    >
      <h2 id={heading}>{title}</h2>
      <div id={describes}>{said}</div>
      {children}
    </dialog>
  );
}
