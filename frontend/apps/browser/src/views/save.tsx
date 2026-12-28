import { type RefObject, useEffect, useState } from 'react';
import { type SaveResult, save, subscribe } from '../state/saved.ts';
import { Dialog } from './dialog.tsx';
import { Icon } from './icon.tsx';

const UNNAMED = 'Untitled';

/** What is said of each end of a save; after the first two there is nothing more to do. */
const SAID: Record<SaveResult, string> = {
  saved: 'Saved.',
  already: 'Already saved under this name.',
  'too-many': 'Not saved: at most 200 statements can be saved. Delete one first.',
  'too-large': 'Not saved: saved statements hold at most 1 MiB of text.',
  damaged: 'Not saved: what is stored cannot be read. “Clear local data”, in Saved, removes it.',
  blocked: 'Not saved: this browser does not let the page store anything.',
  'not-written': 'Not saved: the browser did not take it. Its storage may be full.',
};

/** What a press of Save begins with: a statement to name, or why there is none. */
export function opening(statement: string): { statement: string } | { said: string } {
  return statement.trim() ? { statement } : { said: 'Write a statement first.' };
}

/** Saves, and says whether the dialog is done with and what to say. */
export function keep(name: string, statement: string): { done: boolean; said: string } {
  const result = save(name.trim() ? name : UNNAMED, statement);
  return { done: result === 'saved' || result === 'already', said: SAID[result] };
}

interface Props {
  /** The editor's text as it then is. */
  text: () => string;
  /** Holds what is to be called at each change of that text. */
  edited: RefObject<(() => void) | undefined>;
}

/** Saves the statement in the editor. */
export function Save({ text, edited }: Props) {
  /** The statement being named, as it was at the press; there is a dialog while there is one. */
  const [statement, setStatement] = useState<string>();
  const [name, setName] = useState(UNNAMED);
  /** Beside the button. It holds until the saved list or the editor's text changes. */
  const [said, setSaid] = useState('');
  // A save tells of its new list before what it says of it is set, which therefore stands.
  useEffect(() => subscribe(() => setSaid('')), []);
  useEffect(() => {
    edited.current = () => setSaid('');
  }, [edited]);
  /** In the dialog. */
  const [refused, setRefused] = useState('');
  const close = () => setStatement(undefined);
  const confirm = () => {
    if (statement === undefined) return;
    const end = keep(name, statement);
    setRefused(end.done ? '' : end.said);
    if (!end.done) return;
    setSaid(end.said);
    close();
  };
  return (
    <>
      <button
        type="button"
        className="btn plain"
        aria-label="Save statement"
        onClick={({ detail }) => {
          if (detail > 1) return;
          const begun = opening(text());
          setSaid('said' in begun ? begun.said : '');
          if ('said' in begun) return;
          setName(UNNAMED);
          setRefused('');
          setStatement(begun.statement);
        }}
        // A held key does not open it again as soon as it is shut.
        onKeyDown={(event) => {
          if (event.repeat && event.key === 'Enter') event.preventDefault();
        }}
      >
        <Icon name="saved" />
        Save
      </button>
      <p className="save-said" role="status">
        {said}
      </p>
      <Dialog
        open={statement !== undefined}
        title="Save statement"
        onClose={close}
        said={
          <p>
            Saved on this device only. The text can be read by anyone who can open this browser
            profile.
          </p>
        }
      >
        <label className="saved-name">
          Name
          <input
            type="text"
            autoComplete="off"
            value={name}
            onChange={(event) => setName(event.target.value)}
            // Selected, so that typing takes the place of what is offered.
            onFocus={(event) => event.target.select()}
            onKeyDown={(event) => {
              if (event.key !== 'Enter') return;
              event.preventDefault();
              // Neither the key still held from the button nor the one that ends a composed word.
              if (!event.repeat && !event.nativeEvent.isComposing) confirm();
            }}
          />
        </label>
        <p className="saved-refused" role="status">
          {refused}
        </p>
        <div className="actions">
          <button type="button" onClick={close}>
            Cancel
          </button>
          <button type="button" className="run" onClick={confirm}>
            Save
          </button>
        </div>
      </Dialog>
    </>
  );
}
