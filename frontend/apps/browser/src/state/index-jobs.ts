/**
 * The create that is sent from this page and the jobs started from it, followed to their ends. All
 * of it is memory only. Nothing here reads by itself: the page has the clock make the reads for as
 * long as it is open.
 */
import { createIndex, listIndexes, readIndexJob } from '@grax/client';
import type { ErrorCode, IndexDescriptor, IndexJobState } from '@grax/wire';
import { isStale, outdate } from './admin.ts';
import { type HandedJob, listChanged, takeJobs } from './index-link.ts';

export interface Job {
  readonly key: number;
  readonly kind: 'create' | 'drop';
  readonly label: string;
  readonly property: string;
  /** None where the server took the change and could send no job number. */
  readonly id: number | undefined;
  /** `untracked` has no number to be asked by; `gone` is one that the server no longer keeps. */
  readonly state: IndexJobState | 'untracked' | 'gone';
  readonly progress: bigint | null;
  /** The server's reason; `undefined` until the job itself has been read. */
  readonly error: string | null | undefined;
  /** The last read of it failed. */
  readonly missed: boolean;
}

/** A create that was not taken, or of which that is not known. */
export interface Note {
  readonly key: number;
  readonly label: string;
  readonly property: string;
  /** The server's code where it refused; none where the outcome is unknown. */
  readonly code: ErrorCode | undefined;
  /** What the list was last found to hold of it; `undefined` until it has been read. */
  readonly held: IndexDescriptor['state'] | 'absent' | 'unread' | undefined;
}

export interface Draft {
  readonly label: string;
  readonly property: string;
}

export interface Page {
  /** The newest first. */
  readonly jobs: readonly Job[];
  readonly sending: Draft | undefined;
  readonly note: Note | undefined;
  /** What is in the form. */
  readonly draft: Draft;
  /** What was last announced. */
  readonly said: string;
}

const EMPTY: Draft = { label: '', property: '' };

const listeners = new Set<() => void>();
let current: Page = { jobs: [], sending: undefined, note: undefined, draft: EMPTY, said: '' };
let keys = 0;

export const get = (): Page => current;

export function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

function publish(change: Partial<Page>): void {
  current = { ...current, ...change };
  for (const listener of listeners) listener();
}

export const write = (draft: Draft): void => publish({ draft });
export const say = (said: string): void => publish({ said });
export const dismiss = (): void => publish({ note: undefined });

/** Whether there is still something to ask of the server about it. */
export const running = (job: Job): boolean =>
  job.id !== undefined &&
  (job.state === 'building' ||
    job.state === 'dropping' ||
    // Its reason is only in the job.
    (job.state === 'failed' && job.error === undefined));

export const clearFinished = (): void => publish({ jobs: current.jobs.filter(running) });

/** An index's name as it is announced: a name has no bound, an announcement does. */
const spoken = (label: string, property: string) =>
  `:${label.slice(0, 100)}(${property.slice(0, 100)})`;

const named = (kind: Job['kind'], label: string, property: string) =>
  `${kind === 'create' ? 'Create' : 'Drop'} ${spoken(label, property)}`;

const ENDED: Partial<Record<Job['state'], string>> = {
  online: 'the index is online',
  removed: 'the index is dropped',
  failed: 'failed',
  cancelled: 'cancelled',
  gone: 'the job is no longer known',
};

export function follow({ kind, label, property, answer }: HandedJob): void {
  keys += 1;
  const taken = answer.kind === 'accepted';
  const job: Job = {
    key: keys,
    kind,
    label,
    property,
    id: taken ? answer.jobId : undefined,
    state: taken ? answer.state : 'untracked',
    progress: null,
    error: undefined,
    missed: false,
  };
  const end = ENDED[job.state] ?? (taken ? 'started' : 'accepted');
  publish({ jobs: [job, ...current.jobs], said: `${named(kind, label, property)}: ${end}.` });
  listChanged();
}

takeJobs(follow);

/** Sends one create, once. A call while one is on its way does nothing. */
export async function create(label: string, property: string): Promise<void> {
  if (current.sending) return;
  const sent = { label, property };
  publish({ sending: sent, note: undefined, said: '' });
  const answer = await createIndex(label, property);
  if (answer.kind === 'accepted' || answer.kind === 'committed') {
    const { draft } = current;
    // What has been typed since stays.
    const same = draft.label.trim() === label && draft.property.trim() === property;
    publish({ sending: undefined, ...(same && { draft: EMPTY }) });
    follow({ kind: 'create', label, property, answer });
    return;
  }
  if (answer.kind === 'version-mismatch') outdate();
  if (answer.kind === 'invalid-name') {
    publish({ sending: undefined, said: 'The server cannot take this name. Nothing was sent.' });
    return;
  }
  keys += 1;
  publish({
    sending: undefined,
    note: {
      key: keys,
      label,
      property,
      code: answer.kind === 'refused' ? answer.code : undefined,
      held: undefined,
    },
  });
  listChanged();
}

/** Reads the list for what it holds of the note's index, as the clock asks. */
export async function readHeld(): Promise<boolean> {
  const { note } = current;
  if (!note || isStale()) return false;
  const result = await listIndexes();
  if (result.kind === 'version-mismatch') outdate();
  if (current.note?.key !== note.key) return false;
  const read = result.kind === 'read';
  const held = read
    ? (result.indexes.find((i) => i.label === note.label && i.property === note.property)?.state ??
      'absent')
    : 'unread';
  if (held !== current.note.held) {
    const name = spoken(note.label, note.property);
    const about = note.code
      ? `The server refused to create ${name}.`
      : `Whether ${name} was created is not known.`;
    const list =
      held === 'unread'
        ? 'The list could not be read.'
        : held === 'absent'
          ? 'It is not in the list.'
          : `It is in the list, ${held}.`;
    // Announced when first found: a later change shows, and speaks over no job's end.
    const first = current.note.held === undefined || current.note.held === 'unread';
    publish({ note: { ...current.note, held }, ...(first && { said: `${about} ${list}` }) });
  }
  return read;
}

function update(key: number, change: Partial<Job>): void {
  const before = current.jobs.find((job) => job.key === key);
  if (!before) return;
  const after = { ...before, ...change };
  const ended = running(before) && !running(after);
  const said = ended
    ? `${named(after.kind, after.label, after.property)}: ${ENDED[after.state] ?? after.state}.${
        after.state === 'failed' && after.error ? ` ${after.error.slice(0, 200)}` : ''
      }`
    : current.said;
  publish({ jobs: current.jobs.map((job) => (job.key === key ? after : job)), said });
  if (ended) listChanged();
}

async function readJob(job: Job): Promise<boolean> {
  if (job.id === undefined) return true;
  const result = await readIndexJob(job.id);
  if (result.kind === 'version-mismatch') {
    outdate();
    return false;
  }
  if (result.kind === 'failed') {
    update(job.key, { missed: true });
    return false;
  }
  const found = result.kind === 'read' ? result.job : undefined;
  // A number that now names another job is one whose job is no longer kept.
  const same =
    found?.kind === job.kind && found.label === job.label && found.property === job.property;
  update(
    job.key,
    found && same
      ? { state: found.state, progress: found.progress, error: found.error, missed: false }
      : { state: 'gone', error: null, missed: false },
  );
  return true;
}

/** Reads every job that has not ended, as the clock asks. */
export async function readJobs(): Promise<boolean> {
  if (isStale()) return false;
  const all = await Promise.all(current.jobs.filter(running).map(readJob));
  return all.every(Boolean);
}
