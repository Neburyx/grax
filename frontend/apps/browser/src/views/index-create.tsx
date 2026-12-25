/** "Create an index" and "Started from this page" on the Indexes page. */
import { writable } from '@grax/language';
import {
  type FormEvent,
  type ReactNode,
  useEffect,
  useRef,
  useState,
  useSyncExternalStore,
} from 'react';
import type { Mark } from '../format/words.ts';
import {
  clock,
  EVERY_MS,
  isReadOnly,
  isStale,
  READ_ONLY_SAID,
  subscribeConsole,
} from '../state/admin.ts';
import {
  clearFinished,
  create,
  dismiss,
  get,
  type Job,
  type Note,
  readHeld,
  readJobs,
  running,
  say,
  subscribe,
  write,
} from '../state/index-jobs.ts';
import * as schema from '../state/schema.ts';
import { DbText } from './db-text.tsx';
import { EndMark } from './mark.tsx';

/** How long after one read of the running jobs the next is made. */
const FOLLOW_MS = 1_000;
const NAME_LIMIT = 200;
const ERROR_LIMIT = 2_000;

type Field = 'label' | 'property';
const FIELDS: readonly { field: Field; title: string; names: 'labels' | 'propertyKeys' }[] = [
  { field: 'label', title: 'Label', names: 'labels' },
  { field: 'property', title: 'Property', names: 'propertyKeys' },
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
    :<DbText text={label} limit={NAME_LIMIT} />(
    <DbText text={property} limit={NAME_LIMIT} />)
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

export function IndexCreate() {
  const { jobs, sending, note, draft, said } = useSyncExternalStore(subscribe, get, get);
  const names = useSyncExternalStore(schema.subscribe, schema.names, schema.names);
  const readOnly = useSyncExternalStore(subscribeConsole, isReadOnly, isReadOnly);
  const stale = useSyncExternalStore(subscribeConsole, isStale, isStale);
  const [wrong, setWrong] = useState<{ field: Field; text: string }>();
  const inputs = useRef<Partial<Record<Field, HTMLInputElement | null>>>({});
  const jobsHeading = useRef<HTMLHeadingElement>(null);

  const following = !stale && jobs.some(running);
  useEffect(() => {
    if (following) return clock.register(readJobs, FOLLOW_MS);
  }, [following]);
  const noted = stale ? undefined : note?.key;
  useEffect(() => {
    if (noted !== undefined) return clock.register(readHeld, EVERY_MS);
  }, [noted]);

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
        {note && (
          <Notice
            note={note}
            stale={stale}
            onDismiss={() => {
              dismiss();
              inputs.current.label?.focus();
            }}
          />
        )}
        <form
          className="inline"
          noValidate
          onSubmit={submit}
          // A held key sends once.
          onKeyDown={(event) => {
            if (event.repeat && event.key === 'Enter') event.preventDefault();
          }}
        >
          {FIELDS.map(({ field, title, names: kind }) => (
            <div className="admin-field" key={field}>
              <label htmlFor={`index-${field}`}>{title}</label>
              <input
                id={`index-${field}`}
                ref={(element) => {
                  inputs.current[field] = element;
                }}
                className="mono"
                list={`index-${field}-names`}
                value={draft[field]}
                autoComplete="off"
                autoCapitalize="off"
                spellCheck={false}
                aria-invalid={wrong?.field === field}
                aria-describedby={wrong?.field === field ? 'index-wrong' : undefined}
                onChange={(event) => {
                  write({ ...get().draft, [field]: event.target.value });
                  setWrong(undefined);
                }}
              />
              <datalist id={`index-${field}-names`}>
                {names[kind].filter(writable).map((name) => (
                  <option key={name} value={name} />
                ))}
              </datalist>
            </div>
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
