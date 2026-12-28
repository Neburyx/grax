/**
 * The Overview, under its head: what the server says of its readiness, then its figures. A figure
 * the server has no name for is not listed; one it cannot give is "Unavailable" with why, never 0.
 */
import { type Metrics, readSeries } from '@grax/client';
import type { Health } from '@grax/wire';
import { type ReactNode, useSyncExternalStore } from 'react';
import { get, read, type Source, subscribe, type Why } from '../state/overview.ts';
import { timeOf, useRead } from './fresh.tsx';
import { Icon } from './icon.tsx';

type Reason = Health['reasons'][number];

/** A sample this many seconds old or older is marked with its age. */
const OLD_SECONDS = 10;

const FAILED: Record<Why, string> = {
  network: 'No answer came from the server.',
  refused: 'The server refused the request.',
  malformed: 'The answer could not be understood.',
  'too-large': 'The answer is too large to read.',
  overdue: 'The server did not answer in time.',
  aborted: 'The read was given up.',
};

/** Why the server has no value for a series, by the codes it gives. */
const UNAVAILABLE = new Map([
  ['not_sampled', 'Not read yet. The server reads it once it has been asked.'],
  ['read_failed', 'The server could not read it.'],
  ['timed_out', 'The read did not finish in time.'],
  ['unsupported_platform', 'The server cannot read it on this system.'],
  ['unreadable_rows', 'A stored row it depends on cannot be read.'],
  ['row_budget', 'There are more stored rows than one read goes through.'],
]);

const REASONS: Record<Reason, readonly [title: string, detail: string]> = {
  lifecycle_failed: [
    'The service has failed',
    'It takes no new work. The server log has the cause.',
  ],
  stopped: ['The server has stopped', 'It takes no new work.'],
  stopping: ['The server is stopping', 'It takes no new work.'],
  draining: ['The server is draining', 'It is finishing what is open before it stops.'],
  storage_failed: ['Storage has failed', 'The server log has the cause.'],
  write_unavailable: [
    'Writes are refused after a storage error',
    'The store does not accept writes. The server log has the cause.',
  ],
  write_check_failing: [
    'The write check is failing',
    'The server’s test of whether the store can accept a write does not pass.',
  ],
  read_check_failing: [
    'The read check is failing',
    'The server’s test of whether the store can be read does not pass.',
  ],
  storage_unknown: [
    'Storage health is unknown',
    'The server has no current, complete reading of the store.',
  ],
  maintenance: ['Maintenance is running', 'New reads are refused until it ends.'],
  writer_stopped: ['The writer has stopped', 'The server log has the cause.'],
  scheduler_stopped: [
    'Index work has stopped',
    'New and dropped indexes do not finish while it is stopped. The server log has the cause.',
  ],
  stalled: ['Writes are held back', 'The storage engine is delaying or stopping writes.'],
  memory_pressure: [
    'Memory pressure',
    'The server is short of memory, or could not read whether it is.',
  ],
  scheduler_failing: [
    'Index work keeps failing',
    'It is retried at the longest interval. New and dropped indexes do not finish until it works again. The server log has the cause.',
  ],
};

const STORAGE = {
  healthy: 'Healthy',
  stalled: 'Writes held back',
  write_unavailable: 'Writes refused',
  failed: 'Failed',
} as const;

/** Whole numbers with separators; a `bigint` stays exact. */
const count = (value: bigint) => value.toLocaleString('en-US');

const UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB', 'EiB'];

/** A size in the largest unit it fills, one decimal under ten of it. */
function size(bytes: bigint): string {
  let unit = 0;
  let one = 1n;
  // At 1023.5 of a unit it would be written as 1024 of it.
  while (unit < UNITS.length - 1 && bytes * 2n >= one * 2047n) {
    one *= 1024n;
    unit += 1;
  }
  if (unit === 0) return `${bytes} B`;
  const tenths = (bytes * 10n + one / 2n) / one;
  const shown = tenths < 100n ? `${tenths / 10n}.${tenths % 10n}` : `${(bytes + one / 2n) / one}`;
  return `${shown} ${UNITS[unit]}`;
}

/** A size, with its exact number of bytes on hover and for a screen reader. */
function Size({ bytes }: { bytes: bigint }) {
  if (bytes < 1024n) return `${bytes} B`;
  const exact = `${count(bytes)} bytes`;
  return (
    <>
      <span title={exact}>{size(bytes)}</span>
      <span className="sr"> ({exact})</span>
    </>
  );
}

/** How old a sample was when the answer that gave it came: the page's words do not move on. */
function age(seconds: number, at: number): string {
  const whole = Math.floor(seconds);
  const old =
    whole < 120
      ? `${whole} s`
      : whole < 7200
        ? `${Math.floor(whole / 60)} min`
        : `${Math.floor(whole / 3600)} h`;
  return `Read ${old} before ${timeOf(at)}`;
}

interface Row {
  readonly name: string;
  readonly value: ReactNode;
  readonly why?: string | undefined;
}

const unavailable = (name: string, why: string): Row => ({
  name,
  value: <span className="na">Unavailable</span>,
  why,
});

/** While a source has nothing: the rows say why, or that it is being read. */
function missing(name: string, source: Source<unknown>, what: string): Row {
  return source.state === 'failed'
    ? unavailable(name, `${what} could not be read. ${FAILED[source.why]}`)
    : { name, value: <span className="quiet">Reading…</span> };
}

interface Figure {
  readonly name: string;
  readonly metric: string;
  readonly series?: string;
  /** The group of samples whose age is this one's. */
  readonly group: 'engine' | 'files' | 'index';
  readonly bytes?: boolean;
  /** What the server says of how far the figure can be taken. */
  readonly note?: string;
}

/** One figure of the metrics text, or `undefined` if the server has no such series. */
function figure(of: Figure, source: Source<Metrics>): Row | undefined {
  const { name, metric, series = '', group, bytes, note } = of;
  if (source.state !== 'read') return missing(name, source, 'The metrics');
  const found = readSeries(source.value, metric, series);
  if (found.kind === 'absent') return undefined;
  if (found.kind === 'unavailable') {
    const why =
      UNAVAILABLE.get(found.reason) ?? `The server gives this reason: ${found.reason || 'none'}.`;
    return unavailable(name, why);
  }
  const { integer } = found.sample;
  if (integer === undefined || integer < 0n) {
    return unavailable(name, 'The server gave a figure that is not a whole number.');
  }
  const seconds = source.value.ages.get(group);
  const marks = [
    found.partial && 'Partial: something is left uncounted',
    note,
    seconds !== undefined && seconds >= OLD_SECONDS && age(seconds, source.at),
  ].filter(Boolean);
  return {
    name,
    value: bytes ? <Size bytes={integer} /> : count(integer),
    why: marks.join(' · ') || undefined,
  };
}

const SPACE: readonly Figure[] = [
  {
    name: 'Live data',
    metric: 'store_live_data_bytes_estimate',
    group: 'engine',
    bytes: true,
    note: 'Estimate, of table files only',
  },
  { name: 'On disk', metric: 'store_physical_bytes', group: 'files', bytes: true },
  {
    name: 'Could be freed by compaction',
    metric: 'store_reclaimable_bytes_estimate',
    group: 'engine',
    bytes: true,
    note: 'Estimate',
  },
  { name: 'Write-ahead log', metric: 'store_wal_bytes', group: 'files', bytes: true },
  { name: 'Free on this disk', metric: 'store_disk_free_bytes', group: 'files', bytes: true },
];

const INDEX_WORK: readonly Figure[] = [
  {
    name: 'Being built',
    metric: 'store_index_generations',
    series: 'state=building',
    group: 'index',
  },
  { name: 'Failed', metric: 'store_index_generations', series: 'state=failed', group: 'index' },
];

/** The rows that come from `/health`, by name, with the same names whether it was read or not. */
function fromHealth(names: readonly string[], source: Source<Health>): Row[] {
  return names.map((name) => missing(name, source, 'Health'));
}

const NOW = [
  'Reads open',
  'Reads waiting',
  'Writes open',
  'Memory reserved',
  'Storage',
  'Storage errors in the background',
  'Memory pressure',
];
const SERVER = ['Version', 'Storage engine', 'Storage format'];

function now(health: Health, at: number): Row[] {
  const { state, observedAgeMs, backgroundErrors } = health.storageHealth;
  const old =
    observedAgeMs !== undefined && observedAgeMs >= BigInt(OLD_SECONDS * 1000)
      ? age(Number(observedAgeMs / 1000n), at)
      : undefined;
  return [
    { name: 'Reads open', value: count(health.activeReads) },
    { name: 'Reads waiting', value: count(health.readQueueDepth) },
    { name: 'Writes open', value: count(health.activeWrites) },
    {
      name: 'Memory reserved',
      value: <Size bytes={health.reservedBytes} />,
      why: 'From the memory budget, fixed reservations such as the store cache included',
    },
    state === 'unknown'
      ? unavailable('Storage', 'The server has no current reading of the store.')
      : { name: 'Storage', value: STORAGE[state], why: old },
    backgroundErrors === undefined
      ? unavailable(
          'Storage errors in the background',
          observedAgeMs === undefined
            ? 'No reading of the store has ended yet.'
            : 'The server could not read the count.',
        )
      : { name: 'Storage errors in the background', value: count(backgroundErrors), why: old },
    health.memoryPressure === 'unknown'
      ? unavailable('Memory pressure', 'The server has no current reading of it.')
      : { name: 'Memory pressure', value: health.memoryPressure === 'clear' ? 'No' : 'Yes' },
  ];
}

const server = (health: Health): Row[] => [
  { name: 'Version', value: health.buildVersion },
  { name: 'Storage engine', value: health.storageEngine },
  { name: 'Storage format', value: `${health.schemaVersion}` },
];

/** What a held reason still waited for when health was read. */
function held({ conditionObserved, remainingMs }: Health['holds'][number], at: number): string {
  const seconds = count((remainingMs + 999n) / 1000n);
  return conditionObserved === 'absent'
    ? `At ${timeOf(at)} it had recovered. The server was then to wait ${seconds} more seconds before counting this as over, so that it does not switch back and forth.`
    : `At ${timeOf(at)} the server could not tell whether it was over. It was then to count it for at least ${seconds} more seconds.`;
}

interface Verdict {
  readonly tone: 'ok' | 'warn' | 'fail' | 'unk';
  readonly title: string;
  readonly text: string;
}

function verdict(source: Source<Health>): Verdict {
  if (source.state === 'unread') {
    return { tone: 'unk', title: 'Reading…', text: 'The server has not answered yet.' };
  }
  if (source.state === 'failed') {
    return {
      tone: 'unk',
      title: 'Readiness unknown',
      text: `Health could not be read. ${FAILED[source.why]}`,
    };
  }
  const { readiness, reasons } = source.value;
  if (readiness === 'ready') {
    return { tone: 'ok', title: 'Ready', text: 'The server accepts reads and writes.' };
  }
  if (readiness === 'degraded') {
    return {
      tone: 'warn',
      title: 'Ready, with a problem',
      text: 'The server still takes work, but something needs attention.',
    };
  }
  return reasons[0] === 'maintenance'
    ? {
        tone: 'warn',
        title: 'Not ready',
        text: 'The server is up, but refuses new reads for now.',
      }
    : {
        tone: 'fail',
        title: 'Not ready',
        text: 'The server says it should not be given work. The most serious reason comes first.',
      };
}

function Band({ source }: { source: Source<Health> }) {
  const { tone, title, text } = verdict(source);
  const health = source.state === 'read' ? source.value : undefined;
  const at = source.state === 'read' ? source.at : 0;
  return (
    <section className={`verdict ${tone}`} aria-labelledby="verdict-title">
      <h2 id="verdict-title">
        <Icon name={tone === 'ok' ? 'check' : 'warn'} />
        {title}
      </h2>
      <p>{text}</p>
      {health && health.reasons.length > 0 && (
        <ol>
          {health.reasons.map((reason) => {
            const [name, detail] = REASONS[reason];
            const hold = health.holds.find((each) => each.reason === reason);
            return (
              <li key={reason}>
                <b>{name}</b> <code>{hold ? `${reason} · held` : reason}</code>
                <p>{hold ? held(hold, at) : detail}</p>
              </li>
            );
          })}
        </ol>
      )}
    </section>
  );
}

function Group({ title, rows }: { title: string; rows: readonly (Row | undefined)[] }) {
  const shown = rows.filter((row) => row !== undefined);
  if (shown.length === 0) return null;
  return (
    <section>
      <h2>{title}</h2>
      <dl className="facts">
        {shown.map(({ name, value, why }) => (
          <div key={name}>
            <dt>{name}</dt>
            <dd>
              {value}
              {why && <span className="why">{why}</span>}
            </dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

export function AdminOverview() {
  useRead(read);
  const { health, metrics } = useSyncExternalStore(subscribe, get, get);
  const answered = health.state === 'read' ? health.value : undefined;
  return (
    <div className="overview">
      <Band source={health} />
      <div className="cols">
        <Group
          title="Now"
          rows={health.state === 'read' ? now(health.value, health.at) : fromHealth(NOW, health)}
        />
        <Group title="Space" rows={SPACE.map((each) => figure(each, metrics))} />
        <Group title="Index work" rows={INDEX_WORK.map((each) => figure(each, metrics))} />
        <Group title="Server" rows={answered ? server(answered) : fromHealth(SERVER, health)} />
      </div>
    </div>
  );
}
