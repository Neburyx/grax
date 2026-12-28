/**
 * The creates sent from this page and the jobs started from it, followed to their ends. All of it
 * is memory only. Nothing here reads by itself: the page has the clock make the reads for as long as
 * it is open.
 */
import { createIndex, readIndexJob } from '@grax/client';
import type { ErrorCode, IndexDescriptor, IndexJobState } from '@grax/wire';
import { shorten } from '../shorten.ts';
import { clock, isStale, outdate } from './admin.ts';
import {
  capped,
  type HandedJob,
  keyOf,
  type ListRead,
  lastRead,
  listChanged,
  onListRead,
  takeJobs,
} from './index-link.ts';
import { reload as reloadSchema } from './schema.ts';

/** No more jobs than this are asked about at once. */
export const MAX_JOB_READS = 4;
/** The most jobs that have ended that stay listed. */
export const MAX_ENDED_JOBS = 100;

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
  /** The number of the newest read of the list asked for when the answer came. */
  readonly after: number;
  /** An earlier create of the same index got no clear answer, and may still be applied. */
  readonly earlier: boolean;
}

export interface Draft {
  readonly label: string;
  readonly property: string;
}

export interface Page {
  /** The newest first. */
  readonly jobs: readonly Job[];
  readonly sending: Draft | undefined;
  /** One for an index, the newest first. */
  readonly notes: readonly Note[];
  /** How many notes of creates with no known end had to be let go. */
  readonly lost: number;
  /** What is in the form. */
  readonly draft: Draft;
  /** What was last announced. */
  readonly said: string;
}

const EMPTY: Draft = { label: '', property: '' };

const listeners = new Set<() => void>();
let current: Page = {
  jobs: [],
  sending: undefined,
  notes: [],
  lost: 0,
  draft: EMPTY,
  said: '',
};
let keys = 0;
/** Counts what is written to the form. */
let written = 0;
/** The jobs that are being asked about. */
const reading = new Set<number>();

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

export function write(draft: Draft): void {
  written += 1;
  publish({ draft });
}
export const say = (said: string): void => publish({ said });
export const dismiss = (note: Note): void =>
  publish({ notes: current.notes.filter((each) => each.key !== note.key) });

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
  `:${shorten(label, 100)}(${shorten(property, 100)})`;

const named = (kind: Job['kind'], label: string, property: string) =>
  `${kind === 'create' ? 'Create' : 'Drop'} ${spoken(label, property)}`;

const ENDED: Partial<Record<Job['state'], string>> = {
  online: 'the index is online',
  removed: 'the index is dropped',
  failed: 'failed',
  cancelled: 'cancelled',
  gone: 'the job is no longer known',
};

/** Every running job, and no more than `MAX_ENDED_JOBS` of the others, the newest. */
function bounded(jobs: readonly Job[]): readonly Job[] {
  let ended = 0;
  return jobs.filter((job) => {
    if (running(job)) return true;
    ended += 1;
    return ended <= MAX_ENDED_JOBS;
  });
}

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
  publish({
    jobs: bounded([job, ...current.jobs]),
    said: `${named(kind, label, property)}: ${end}.`,
  });
  listChanged();
}

takeJobs(follow);

/** What the list has been found to hold of it says what became of it. */
const resolved = (note: Note) =>
  note.held !== undefined &&
  note.held !== 'unread' &&
  (note.code !== undefined || note.held !== 'absent');

/** Sends one create, once. A call while one is on its way does nothing. */
export async function create(label: string, property: string): Promise<void> {
  if (current.sending) return;
  const sent = { label, property };
  const untouched = written;
  publish({ sending: sent, said: '' });
  const answer = await createIndex(label, property);
  const key = keyOf(sent);
  const others = current.notes.filter((note) => keyOf(note) !== key);
  if (answer.kind === 'accepted' || answer.kind === 'committed') {
    // What has been typed since stays, though it may read the same.
    publish({
      sending: undefined,
      notes: others,
      ...(written === untouched && { draft: EMPTY }),
    });
    follow({ kind: 'create', label, property, answer });
    // The server has the two names now.
    void reloadSchema();
    return;
  }
  if (answer.kind === 'version-mismatch') outdate();
  if (answer.kind === 'invalid-name') {
    publish({ sending: undefined, said: 'The server cannot take this name. Nothing was sent.' });
    return;
  }
  keys += 1;
  const code = answer.kind === 'refused' ? answer.code : undefined;
  const before = current.notes.find((note) => keyOf(note) === key);
  const note: Note = {
    key: keys,
    label,
    property,
    code,
    held: undefined,
    after: lastRead(),
    earlier: code !== undefined && !!before && (before.code === undefined || before.earlier),
  };
  const { kept, lost } = capped([note, ...others], resolved);
  publish({ sending: undefined, notes: kept, lost: current.lost + lost });
  listChanged();
}

/** Takes what a read of the list holds of each note's index, one asked for after its answer. */
function hold({ read, indexes }: ListRead): void {
  const found = new Map(indexes?.map((index) => [keyOf(index), index.state]));
  const said: string[] = [];
  let changed = false;
  const notes = current.notes.map((note) => {
    if (read <= note.after) return note;
    const held: Note['held'] = indexes ? (found.get(keyOf(note)) ?? 'absent') : 'unread';
    if (held === note.held) return note;
    changed = true;
    // Announced when first found: a later change shows, and speaks over no job's end.
    if (note.held === undefined || note.held === 'unread') {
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
      said.push(`${about} ${list}`);
    }
    return { ...note, held };
  });
  if (changed) publish({ notes, ...(said.length > 0 && { said: said.join(' ') }) });
}

onListRead(hold);

/** An end is kept: nothing read of a job that has ended changes it. */
function update(key: number, change: Partial<Job>): void {
  const before = current.jobs.find((job) => job.key === key);
  if (!before || !running(before)) return;
  const after = { ...before, ...change };
  const ended = !running(after);
  const said = ended
    ? `${named(after.kind, after.label, after.property)}: ${ENDED[after.state] ?? after.state}.${
        after.state === 'failed' && after.error ? ` ${after.error.slice(0, 200)}` : ''
      }`
    : current.said;
  const jobs = current.jobs.map((job) => (job.key === key ? after : job));
  publish({ jobs: ended ? bounded(jobs) : jobs, said });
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

/**
 * Reads every job that has not ended and is not being read already, `MAX_JOB_READS` at a time, as
 * the clock asks. A job has one read on its way at most, so that none can end after a newer one.
 */
export async function readJobs(): Promise<boolean> {
  if (isStale()) return false;
  const waiting = current.jobs.filter((job) => running(job) && !reading.has(job.key));
  let asked = 0;
  let all = true;
  const work = async () => {
    // The page may be hidden, or left unused, while a long queue is worked through.
    while (reading.size < MAX_JOB_READS && !isStale() && !clock.get().paused) {
      const job = waiting.shift();
      if (!job) return;
      reading.add(job.key);
      asked += 1;
      try {
        if (!(await readJob(job))) all = false;
      } finally {
        reading.delete(job.key);
      }
    }
  };
  await Promise.all(Array.from({ length: MAX_JOB_READS }, work));
  return asked > 0 && all;
}
