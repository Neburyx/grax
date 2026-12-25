import { useEffect, useId, useRef, useState, useSyncExternalStore } from 'react';
import { csvBlob } from '../format/csv.ts';
import { jsonBlob } from '../format/download-json.ts';
import type { Table } from '../format/json.ts';
import { PRODUCT } from '../name.ts';
import type { Entry } from '../state/controller.ts';
import { Dialog } from './dialog.tsx';
import { IconButton } from './icon.tsx';
import { boxOf } from './mark.tsx';

/** How long the address of a file is kept after the download has been asked for. */
const RELEASE_MS = 45_000;
/** Time for the page to draw, or to take what was pressed meanwhile, before what comes next. */
const PAUSE_MS = 50;

const FORMATS = [
  {
    format: 'csv',
    name: 'CSV',
    make: csvBlob,
    about:
      "For spreadsheets. A text or column name that starts with =, +, -, @, a tab or a line break, or with a full-width =, +, - or @, gets a ' in front, so that a spreadsheet does not run it as a formula. Numbers are not changed.",
  },
  {
    format: 'json',
    name: 'JSON',
    make: jsonBlob,
    about: 'Use JSON to keep every value and type exactly.',
  },
] as const;

/** The result whose download is asked about, and the button that asked. */
interface Chosen {
  entry: Entry;
  table: Table;
  from: HTMLElement;
}

let chosen: Chosen | undefined;
const listeners = new Set<() => void>();
const subscribe = (listener: () => void) => {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
};
const get = () => chosen;
function choose(next: Chosen | undefined) {
  chosen = next;
  for (const listener of listeners) listener();
}

/** Has the browser keep the file under the product's name. */
function save(file: Blob, format: string) {
  const address = URL.createObjectURL(file);
  const link = document.createElement('a');
  link.href = address;
  link.download = `${PRODUCT.toLowerCase()}-result.${format}`;
  link.click();
  setTimeout(() => URL.revokeObjectURL(address), RELEASE_MS);
}

const rowsSaid = (count: number) =>
  `${count.toLocaleString('en-US')} ${count === 1 ? 'row' : 'rows'}`;

/** Offers the download of a result, which has ended. */
export function Download({ entry }: { entry: Entry }) {
  const { id, end, table } = entry;
  if (!end || !table) return null;
  return (
    <IconButton
      icon="download"
      label={`Download result ${id}`}
      tip="Download"
      // The second click of a pair asks nothing again.
      onClick={({ detail, currentTarget }) => {
        if (detail <= 1) choose({ entry, table, from: currentTarget });
      }}
      // A held key does not open the dialog again once it has closed.
      onKeyDown={(event) => {
        if (event.repeat && event.key === 'Enter') event.preventDefault();
      }}
    />
  );
}

/** Where the dialog of a download is drawn: once, outside the cards. */
export function DownloadDialog() {
  const asked = useSyncExternalStore(subscribe, get, get);
  const [format, setFormat] = useState<(typeof FORMATS)[number]['format']>('csv');
  const [state, setState] = useState<'idle' | 'making' | 'failed'>('idle');
  /** The next step of a file that has been asked for. While there is one, a press asks nothing. */
  const next = useRef<ReturnType<typeof setTimeout>>(undefined);
  const ids = useId();
  const from = useRef<HTMLElement>(undefined);
  // After the dialog has closed, which its own effect does first.
  useEffect(() => {
    if (asked) from.current = asked.from;
    else if (from.current) {
      // Its card may have been let go while the dialog was open.
      const back = from.current.isConnected
        ? from.current
        : document.querySelector<HTMLElement>('main .run');
      back?.focus();
      from.current = undefined;
    }
  }, [asked]);
  const close = () => {
    // A file not yet made is not made.
    clearTimeout(next.current);
    next.current = undefined;
    setState('idle');
    setFormat('csv');
    choose(undefined);
  };
  /**
   * A large file holds the page while it is made: that is said first. The dialog closes a while
   * after, so that what was pressed meanwhile meets it and not the page beneath.
   */
  const ask = (table: Table) => {
    if (next.current !== undefined) return;
    setState('making');
    next.current = setTimeout(() => {
      try {
        const { make } = FORMATS.find((each) => each.format === format) ?? FORMATS[0];
        save(make(table), format);
      } catch {
        next.current = undefined;
        setState('failed');
        return;
      }
      next.current = setTimeout(close, PAUSE_MS);
    }, PAUSE_MS);
  };
  const end = asked?.entry.end;
  const rows = asked?.table.rows.length ?? 0;
  return (
    <Dialog
      open={asked !== undefined}
      title={asked ? `Download result ${asked.entry.id}` : 'Download result'}
      onClose={close}
      said={
        asked && (
          <>
            <p>{`The file will hold ${rowsSaid(rows)}.`}</p>
            {end && boxOf(end.mark, end.partial) && (
              <p className="partial">
                <strong>This result is not complete.</strong> The file holds only what this page
                kept of it.
              </p>
            )}
          </>
        )
      }
    >
      {asked && (
        <>
          <fieldset className="formats">
            {/* For those who hear the page: the two choices say what they are. */}
            <legend>Format</legend>
            {FORMATS.map((each) => (
              <label key={each.format} className="choice">
                <input
                  type="radio"
                  name={`${ids}format`}
                  value={each.format}
                  checked={format === each.format}
                  onChange={() => setFormat(each.format)}
                  aria-labelledby={`${ids}${each.format}`}
                  aria-describedby={`${ids}${each.format}-about`}
                />
                <span>
                  <b id={`${ids}${each.format}`}>{each.name}</b>
                  <span className="about" id={`${ids}${each.format}-about`}>
                    {each.about}
                  </span>
                </span>
              </label>
            ))}
          </fieldset>
          <p className="making" role="status">
            {state === 'making' && 'Making the file…'}
            {state === 'failed' && 'The file could not be made.'}
          </p>
          <div className="actions">
            <button type="button" onClick={close}>
              Cancel
            </button>
            <button
              type="button"
              className="run"
              // Not disabled, which would take the focus from it.
              aria-disabled={state === 'making'}
              onClick={() => ask(asked.table)}
            >
              {`Download ${rowsSaid(rows)}`}
            </button>
          </div>
        </>
      )}
    </Dialog>
  );
}
