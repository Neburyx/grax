import { type KeyboardEvent, useState, useSyncExternalStore } from 'react';
import { clear as clearHistory } from '../state/history.ts';
import { clearStyles } from '../state/label-colours.ts';
import { clear as clearSaved, get, type Saved, subscribe } from '../state/saved.ts';
import { highlighting, physics } from '../state/switches.ts';
import { choose, current } from '../state/theme.ts';
import { Dialog } from './dialog.tsx';

const CLEARED = 'Local data cleared.';
const NOT_CLEARED =
  'History is cleared. The browser did not let the page clear all it has stored: delete the data of this site in the browser’s settings.';

/**
 * Empties everything stored for this address and port, and the history in memory. Gives what to say
 * of it: a store that the browser would not empty does not keep the other from being emptied.
 */
export function clearLocalData(): string {
  clearHistory();
  // A chosen theme is on the page: it is held in memory, and so stays when the store has lost it.
  if (document.documentElement.dataset.theme) choose(current());
  let done = true;
  for (const store of [() => localStorage, () => sessionStorage]) {
    try {
      store().clear();
    } catch {
      done = false;
    }
  }
  // Tells this tab's drawer, which hears no `storage` event of its own writes.
  if (!clearSaved()) done = false;
  if (!clearStyles()) done = false;
  if (!highlighting.clear()) done = false;
  if (!physics.clear()) done = false;
  return done ? CLEARED : NOT_CLEARED;
}

/** What goes, by what is stored now. */
function deleted({ queries, trouble }: Saved): string {
  if (trouble) return 'This deletes what is stored for saved statements, and this page’s history.';
  const count = queries.length;
  if (count === 0) return 'This deletes this page’s history. No statement is saved.';
  const saved = count === 1 ? '1 saved statement' : `${count} saved statements`;
  return `This deletes ${saved} and this page’s history.`;
}

/** Neither the second click of a pair nor a held key is another press. */
const once = (act: () => void) => ({
  onClick: ({ detail }: { detail: number }) => {
    if (detail <= 1) act();
  },
  onKeyDown: (event: Pick<KeyboardEvent, 'key' | 'repeat' | 'preventDefault'>) => {
    if (event.repeat && event.key === 'Enter') event.preventDefault();
  },
});

/** Clears what this page keeps, once that has been asked for and confirmed. */
export function ClearData() {
  // The third is what a drawing to text reads.
  const stored = useSyncExternalStore(subscribe, get, get);
  const [asking, setAsking] = useState(false);
  const [said, setSaid] = useState('');
  const close = () => setAsking(false);
  return (
    <div className="clear-data">
      <button
        type="button"
        // The button that deletes the last entry gives its place to this one.
        {...once(() => {
          setSaid('');
          setAsking(true);
        })}
      >
        Clear local data
      </button>
      <p role="status">{said}</p>
      <Dialog
        open={asking}
        title="Clear local data?"
        onClose={close}
        said={
          <>
            <p>{deleted(stored)} It cannot be undone. The database is not touched.</p>
            <p>The colours, sizes and texts chosen for labels and types go too.</p>
            <p className="clear-data-note">
              Results, parameters and the editor stay, and the theme and Read-only stay as they are
              until this page is reloaded: then the theme follows the system and Read-only is off.
            </p>
            <p>Other open tabs keep their history and results until they are closed.</p>
          </>
        }
      >
        <div className="actions">
          {/* The first, and so where the dialog starts. */}
          <button type="button" {...once(close)}>
            Cancel
          </button>
          <button
            type="button"
            className="danger"
            {...once(() => {
              setSaid(clearLocalData());
              close();
            })}
          >
            Clear local data
          </button>
        </div>
      </Dialog>
    </div>
  );
}
