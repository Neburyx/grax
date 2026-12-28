/** "Create an index" and "Started from this page" on the Indexes page. */
import { writable } from '@grax/language';
import {
  type FormEvent,
  type KeyboardEvent,
  type ReactNode,
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  useSyncExternalStore,
} from 'react';
import type { Mark } from '../format/words.ts';
import { middle } from '../shorten.ts';
import { clock, isReadOnly, isStale, READ_ONLY_SAID, subscribeConsole } from '../state/admin.ts';
import {
  clearFinished,
  create,
  dismiss,
  get,
  type Job,
  type Note,
  readJobs,
  running,
  say,
  subscribe,
  write,
} from '../state/index-jobs.ts';
import * as schema from '../state/schema.ts';
import { DbText } from './db-text.tsx';
import { Icon } from './icon.tsx';
import { EndMark } from './mark.tsx';

/** How long after one read of the running jobs the next is made. */
const FOLLOW_MS = 1_000;
const NAME_LIMIT = 200;
const ERROR_LIMIT = 2_000;

type Field = 'label' | 'property';
const FIELDS: readonly { field: Field; title: string }[] = [
  { field: 'label', title: 'Label' },
  { field: 'property', title: 'Property' },
];

/** Why the server cannot take this as a name, if it cannot. */
function fault(field: Field, name: string): string | undefined {
  if (writable(name)) return;
  if (name === '') return `Give a ${field}.`;
  if (/^[A-Za-z_]\w*$/.test(name)) {
    return `This ${field} is a reserved word of the query language, so the server cannot take it. Nothing was sent.`;
  }
  return `A ${field} is made of the letters A to Z, digits and _, and does not start with a digit. Nothing was sent.`;
}

const Name = ({ label, property }: { label: string; property: string }) => (
  <code className="ix">
    :<DbText text={middle(label, NAME_LIMIT)} limit={2 * NAME_LIMIT} />(
    <DbText text={middle(property, NAME_LIMIT)} limit={2 * NAME_LIMIT} />)
  </code>
);

/** What the list holds now of an index whose create was not seen to be taken. */
function Held({ note, stale }: { note: Note; stale: boolean }) {
  const name = <Name label={note.label} property={note.property} />;
  if (note.held === undefined || note.held === 'unread') {
    if (stale) return 'Reload this page to see what the list holds.';
    return note.held ? 'The list could not be read. It is tried again.' : 'Reading the list…';
  }
  if (note.held === 'absent') {
    return (
      <>
        {name} is not in the list.
        {!note.code && ' The server may still be working on the request, so it may appear later.'}
      </>
    );
  }
  return (
    <>
      {name} is in the list, {note.held === 'dropping' ? 'being dropped' : note.held}.
      {!note.code && ' Its progress cannot be followed from here.'}
    </>
  );
}

function Notice({ note, stale, onDismiss }: { note: Note; stale: boolean; onDismiss: () => void }) {
  const { code } = note;
  const title =
    code === undefined
      ? 'Outcome unknown.'
      : code === 'INVALID_ARGUMENT'
        ? 'The server cannot take this name.'
        : code === 'INDEX_ALREADY_EXISTS'
          ? 'The index already exists.'
          : 'The server refused this.';
  return (
    <div className={code === undefined ? 'note unk' : 'note fail'}>
      <b>{title}</b>
      <p>
        {code === undefined ? (
          <>
            No clear answer came to creating <Name label={note.label} property={note.property} />.
            It was not sent again.{' '}
          </>
        ) : (
          <>
            <code>{code}</code>{' '}
          </>
        )}
        <Held note={note} stale={stale} />
        {note.earlier && ' An earlier create of it got no clear answer and may still be applied.'}
      </p>
      <button type="button" onClick={onDismiss}>
        Dismiss
      </button>
    </div>
  );
}

const SHOWN: Record<Job['state'], { mark: Mark; words: string }> = {
  building: { mark: 'Running', words: 'Building' },
  dropping: { mark: 'Running', words: 'Dropping' },
  online: { mark: 'Complete', words: 'Online' },
  removed: { mark: 'Complete', words: 'Dropped' },
  failed: { mark: 'Failed', words: 'Failed' },
  cancelled: { mark: 'Stopped', words: 'Cancelled' },
  untracked: { mark: 'Saved, no details', words: 'Accepted' },
  gone: { mark: 'Outcome unknown', words: 'No longer known' },
};

/** A number from the server, whole however large it is. */
const counted = (value: bigint) => value.toLocaleString('en-US');

function sentence({ kind, state, progress, error }: Job): ReactNode {
  switch (state) {
    case 'building':
    case 'dropping':
      if (progress === null) return 'Waiting to start.';
      return `${
        kind === 'create'
          ? `Read up to node id ${counted(progress)}.`
          : `${counted(progress)} ${progress === 1n ? 'entry' : 'entries'} removed.`
      } The server does not say how many are left.`;
    case 'online':
      return 'Statements use it from now on.';
    case 'removed':
      return 'The index and its entries are gone.';
    case 'failed':
      if (error === undefined) return 'Reading the reason…';
      if (!error) return 'The server gave no reason.';
      return (
        <>
          <DbText text={error} limit={ERROR_LIMIT} />
          {!/[.!?]$/.test(error) && '.'}
          {kind === 'create' && ' Nothing else was changed.'}
        </>
      );
    case 'cancelled':
      return 'The job was cancelled before it finished. The list below says what there is now.';
    case 'untracked':
      return 'The server accepted this but could not send a job number, so its progress cannot be followed. Its state is in the list below.';
    case 'gone':
      return 'The server no longer keeps this job, so how it ended cannot be told here. The list below says what there is now.';
  }
}

function JobRow({ job, stale }: { job: Job; stale: boolean }) {
  const { mark, words } = SHOWN[job.state];
  return (
    <li>
      <EndMark mark={mark} label={words} />
      <div>
        <p>
          {job.kind === 'create' ? 'Create' : 'Drop'}{' '}
          <Name label={job.label} property={job.property} />
        </p>
        <p className="quiet">{sentence(job)}</p>
        {running(job) && (stale || job.missed) && (
          <p className="quiet small">
            {stale
              ? 'Reload this page to follow it.'
              : 'The last read of this job failed. It is read again.'}
          </p>
        )}
      </div>
    </li>
  );
}

/** The most names that the list shows at once. */
const SHOWN_NAMES = 100;

/** The names that begin with what is typed, then those that only hold it; capitals aside. */
function narrowed(all: readonly string[], typed: string): readonly string[] {
  if (typed === '') return all;
  const sought = typed.toLowerCase();
  const first: string[] = [];
  const inside: string[] = [];
  for (const name of all) {
    const at = name.toLowerCase().indexOf(sought);
    if (at === 0) first.push(name);
    else if (at > 0) inside.push(name);
  }
  return first.concat(inside);
}

/** Puts the list under its field, or over it where there is more room there, within the window. */
function place(field: HTMLElement, list: HTMLElement): void {
  const at = field.getBoundingClientRect();
  const width = Math.min(at.width, window.innerWidth - 8);
  const below = window.innerHeight - at.bottom - 6;
  const above = at.top - 6;
  const under = below >= Math.min(200, above);
  list.style.width = `${width}px`;
  list.style.left = `${Math.max(4, Math.min(at.left, window.innerWidth - width - 4))}px`;
  list.style.maxHeight = `${Math.max(64, Math.min(280, under ? below : above))}px`;
  list.style.top = `${under ? at.bottom + 2 : at.top - 2 - list.getBoundingClientRect().height}px`;
}

interface ComboProps {
  field: Field;
  title: string;
  value: string;
  wrong: boolean;
  onValue: (value: string) => void;
  input: (element: HTMLInputElement | null) => void;
}

/** A field that takes any text, with the schema's names to choose from. */
function Combo({ field, title, value, wrong, onValue, input }: ComboProps) {
  const read = useSyncExternalStore(schema.subscribe, schema.get, schema.get);
  const [open, setOpen] = useState(false);
  /** Whether what is in the field has been typed since the list opened: only that narrows it. */
  const [typed, setTyped] = useState(false);
  const [active, setActive] = useState(-1);
  const box = useRef<HTMLInputElement>(null);
  const pop = useRef<HTMLDivElement>(null);
  const options = useRef<HTMLDivElement>(null);

  const kind = field === 'label' ? 'labels' : 'propertyKeys';
  const what = field === 'label' ? 'label' : 'property';
  const plural = field === 'label' ? 'labels' : 'properties';
  // Only what a statement can write can be indexed. Not gone through while the list is closed.
  const offered = () => (read.state === 'read' ? read[kind].filter(writable) : []);
  const all = open ? offered() : [];
  const matching = narrowed(all, typed ? value.trim() : '');
  const shown = matching.slice(0, SHOWN_NAMES);
  const id = `index-${field}`;

  let line: string | undefined;
  if (read.state === 'unread') line = 'The schema has not been read yet.';
  else if (read.state === 'failed') line = 'The schema could not be read. Type the name.';
  else if (all.length === 0) line = `The database has no ${plural} yet. Type the name.`;
  else if (shown.length === 0) line = `No ${what} matches. The name is taken as typed.`;
  else if (matching.length > shown.length) {
    line = `And ${(matching.length - shown.length).toLocaleString('en-US')} more. Type to narrow the list.`;
  }

  /** `at` among the names the list opens with: all of them, its first page. */
  function show(at = offered().slice(0, SHOWN_NAMES).indexOf(value)) {
    if (read.state === 'failed') void schema.reload();
    setTyped(false);
    setActive(at);
    setOpen(true);
  }

  function choose(name: string) {
    onValue(name);
    setOpen(false);
    box.current?.focus();
  }

  // At every drawing: what it holds, and so its height, may have changed.
  useLayoutEffect(() => {
    if (open && box.current && pop.current) place(box.current, pop.current);
  });
  useEffect(() => {
    if (!open) return;
    const move = () => {
      if (box.current && pop.current) place(box.current, pop.current);
    };
    window.addEventListener('scroll', move, true);
    window.addEventListener('resize', move);
    return () => {
      window.removeEventListener('scroll', move, true);
      window.removeEventListener('resize', move);
    };
  }, [open]);
  // The active one in sight, by the list's own scroll: the page's stays.
  useLayoutEffect(() => {
    const list = options.current;
    const option = list?.children[active] as HTMLElement | undefined;
    if (!open || !list || !option) return;
    const at = option.getBoundingClientRect();
    const within = list.getBoundingClientRect();
    if (at.top < within.top) list.scrollTop -= within.top - at.top;
    else if (at.bottom > within.bottom) list.scrollTop += at.bottom - within.bottom;
  }, [open, active]);

  function key(event: KeyboardEvent<HTMLInputElement>) {
    if (event.nativeEvent.isComposing) return;
    if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
      event.preventDefault();
      const down = event.key === 'ArrowDown';
      if (!open) {
        const names = offered().slice(0, SHOWN_NAMES);
        const at = names.indexOf(value);
        show(at >= 0 ? at : down ? 0 : names.length - 1);
      } else if (shown.length > 0) {
        const next = active < 0 ? (down ? 0 : -1) : active + (down ? 1 : -1);
        setActive((next + shown.length) % shown.length);
      }
    } else if (event.key === 'Enter' && open) {
      // Never sends while the list is open: a part of a name would be taken for the name.
      event.preventDefault();
      if (event.repeat) return;
      const name = shown[active];
      if (name === undefined) setOpen(false);
      else choose(name);
    } else if (event.key === 'Escape' && open) {
      event.preventDefault();
      event.stopPropagation();
      setOpen(false);
    } else if (event.key === 'Tab') {
      setOpen(false);
    }
  }

  return (
    <div className="admin-field">
      <label htmlFor={id}>{title}</label>
      <div className="combo">
        <input
          id={id}
          ref={(element) => {
            box.current = element;
            input(element);
          }}
          className="mono"
          role="combobox"
          aria-expanded={open}
          aria-controls={open ? `${id}-list` : undefined}
          aria-autocomplete="list"
          aria-activedescendant={
            open && shown[active] !== undefined ? `${id}-${active}` : undefined
          }
          value={value}
          autoComplete="off"
          autoCapitalize="off"
          spellCheck={false}
          aria-invalid={wrong}
          aria-describedby={wrong ? 'index-wrong' : undefined}
          onChange={(event) => {
            onValue(event.target.value);
            setTyped(true);
            setActive(-1);
            setOpen(true);
          }}
          onClick={() => {
            if (!open) show();
          }}
          onKeyDown={key}
          onBlur={() => setOpen(false)}
        />
        <button
          type="button"
          className="combo-arrow"
          tabIndex={-1}
          aria-label={`Show ${plural}`}
          aria-expanded={open}
          // The focus stays in the field.
          onMouseDown={(event) => event.preventDefault()}
          onClick={({ detail }) => {
            if (detail > 1) return;
            box.current?.focus();
            if (open) setOpen(false);
            else show();
          }}
        >
          <Icon name="down" />
        </button>
        {open && (
          // A press in it, on its scroll bar too, leaves the focus in the field.
          // biome-ignore lint/a11y/noStaticElementInteractions: it only keeps the focus where it is.
          <div className="combo-pop" ref={pop} onMouseDown={(event) => event.preventDefault()}>
            <div
              className="combo-options"
              id={`${id}-list`}
              role="listbox"
              aria-label={title}
              ref={options}
            >
              {shown.map((name, at) => (
                // biome-ignore lint/a11y/useKeyWithClickEvents: the keys are the field's.
                <div
                  key={name}
                  id={`${id}-${at}`}
                  role="option"
                  tabIndex={-1}
                  aria-selected={at === active}
                  onClick={() => choose(name)}
                >
                  <DbText text={name} limit={NAME_LIMIT} />
                </div>
              ))}
            </div>
            {line && <p role="status">{line}</p>}
          </div>
        )}
      </div>
    </div>
  );
}

export function IndexCreate() {
  const { jobs, sending, notes, lost, draft, said } = useSyncExternalStore(subscribe, get, get);
  const readOnly = useSyncExternalStore(subscribeConsole, isReadOnly, isReadOnly);
  const stale = useSyncExternalStore(subscribeConsole, isStale, isStale);
  const [wrong, setWrong] = useState<{ field: Field; text: string }>();
  const inputs = useRef<Partial<Record<Field, HTMLInputElement | null>>>({});
  const jobsHeading = useRef<HTMLHeadingElement>(null);

  const following = !stale && jobs.some(running);
  useEffect(() => {
    if (following) return clock.register(readJobs, FOLLOW_MS);
  }, [following]);

  const off = stale || readOnly || sending !== undefined;

  function submit(event: FormEvent) {
    event.preventDefault();
    // Asked again here: it may have been turned on since the button was drawn.
    if (isStale() || isReadOnly() || get().sending) return;
    const sent = { label: get().draft.label.trim(), property: get().draft.property.trim() };
    for (const { field } of FIELDS) {
      const text = fault(field, sent[field]);
      if (text) {
        setWrong({ field, text });
        say(text);
        inputs.current[field]?.focus();
        return;
      }
    }
    setWrong(undefined);
    void create(sent.label, sent.property);
  }

  return (
    <>
      <section className="index-create" aria-labelledby="index-create-title">
        <h2 id="index-create-title">Create an index</h2>
        <p className="sr" role="status">
          {said}
        </p>
        {lost > 0 && (
          <p className="quiet">
            {lost.toLocaleString('en-US')} older notes on creates with no known outcome are no
            longer kept.
          </p>
        )}
        {notes.map((note) => (
          <Notice
            key={note.key}
            note={note}
            stale={stale}
            onDismiss={() => {
              dismiss(note);
              inputs.current.label?.focus();
            }}
          />
        ))}
        <form
          className="inline"
          noValidate
          onSubmit={submit}
          // A held key sends once.
          onKeyDown={(event) => {
            if (event.repeat && event.key === 'Enter') event.preventDefault();
          }}
        >
          {FIELDS.map(({ field, title }) => (
            <Combo
              key={field}
              field={field}
              title={title}
              value={draft[field]}
              wrong={wrong?.field === field}
              onValue={(value) => {
                write({ ...get().draft, [field]: value });
                setWrong(undefined);
              }}
              input={(element) => {
                inputs.current[field] = element;
              }}
            />
          ))}
          <button
            type="submit"
            className="run"
            aria-disabled={off}
            aria-describedby={stale ? 'stale' : readOnly ? 'index-read-only' : undefined}
            // The second click of a pair sends nothing.
            onClick={(event) => {
              if (event.detail > 1) event.preventDefault();
            }}
          >
            {sending ? 'Creating…' : 'Create index'}
          </button>
        </form>
        {wrong && (
          <p className="wrong" id="index-wrong">
            {wrong.text}
          </p>
        )}
        {readOnly && (
          <p className="read-only" id="index-read-only">
            {READ_ONLY_SAID}
          </p>
        )}
        <p className="quiet small">
          Building reads every node with that label. The database stays usable meanwhile.
        </p>
      </section>
      {jobs.length > 0 && (
        <section className="index-jobs" aria-labelledby="index-jobs-title">
          <div className="index-jobs-head">
            <h2 id="index-jobs-title" ref={jobsHeading} tabIndex={-1}>
              Started from this page
            </h2>
            {!jobs.every(running) && (
              <button
                type="button"
                onClick={(event) => {
                  if (event.detail > 1) return;
                  const left = get().jobs.some(running);
                  clearFinished();
                  say('Finished jobs cleared.');
                  // The button goes with them.
                  (left ? jobsHeading.current : inputs.current.label)?.focus();
                }}
              >
                Clear finished
              </button>
            )}
          </div>
          <ul>
            {jobs.map((job) => (
              <JobRow key={job.key} job={job} stale={stale} />
            ))}
          </ul>
        </section>
      )}
    </>
  );
}
