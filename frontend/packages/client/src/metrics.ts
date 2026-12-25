/**
 * A reader of the server's metrics text. The text is untrusted, so it is bounded in bytes, lines,
 * samples, names and labels. A series with no value stays without one: no number is made for it.
 */

/** The most bytes of text taken, as UTF-8. */
export const MAX_METRICS_BYTES = 1 << 20;
export const MAX_METRICS_LINES = 20_000;
/** The most samples taken, those that describe other series included. */
export const MAX_METRICS_SAMPLES = 5_000;
/** The longest metric or label name. */
export const MAX_METRICS_NAME = 200;
/** The most labels on one sample. */
export const MAX_METRICS_LABELS = 16;
export const MAX_METRICS_LABEL_VALUE = 1_024;
/** The longest value, as it is written. */
export const MAX_METRICS_VALUE = 64;

export type MetricSample = {
  readonly name: string;
  readonly labels: ReadonlyMap<string, string>;
  /** The value as the server wrote it. */
  readonly value: string;
  /** The same value exactly, when it is written as a whole number. */
  readonly integer?: bigint;
};

/** A series is named by its labels as `seriesKey` writes them, empty for one with none. */
export type SeriesMark = { readonly metric: string; readonly series: string };

export type Metrics = {
  readonly kind: 'read';
  readonly samples: readonly MetricSample[];
  readonly unavailable: readonly (SeriesMark & { readonly reason: string })[];
  /** Series whose value leaves something uncounted. */
  readonly partial: readonly SeriesMark[];
  /** Seconds since each group was last observed. A group never observed has no entry. */
  readonly ages: ReadonlyMap<string, number>;
};

export type MetricsText = Metrics | { kind: 'malformed' } | { kind: 'too-large' };

export type SeriesRead =
  | { kind: 'value'; sample: MetricSample; partial: boolean }
  | { kind: 'unavailable'; reason: string }
  /** The text says nothing of this series. */
  | { kind: 'absent' };

/** A series' labels written one way: `name=value` in name order, joined by commas. */
export function seriesKey(labels: ReadonlyMap<string, string>): string {
  return [...labels]
    .sort(([a], [b]) => (a < b ? -1 : 1))
    .map(([name, value]) => `${name}=${value}`)
    .join(',');
}

/** What the text says of one series. */
export function readSeries(read: Metrics, metric: string, series = ''): SeriesRead {
  const marks = (mark: SeriesMark) => mark.metric === metric && mark.series === series;
  const unavailable = read.unavailable.find(marks);
  if (unavailable) return { kind: 'unavailable', reason: unavailable.reason };
  const sample = read.samples.find(
    ({ name, labels }) => name === metric && seriesKey(labels) === series,
  );
  if (!sample) return { kind: 'absent' };
  return { kind: 'value', sample, partial: read.partial.some(marks) };
}

class Refused extends Error {
  readonly kind: 'malformed' | 'too-large';
  constructor(kind: 'malformed' | 'too-large') {
    super(kind);
    this.kind = kind;
  }
}

function within(length: number, most: number): void {
  if (length > most) throw new Refused('too-large');
}

function held<T>(found: T | null | undefined): T {
  if (found === null || found === undefined) throw new Refused('malformed');
  return found;
}

const METRIC_NAME = /[A-Za-z_:][A-Za-z0-9_:]*/y;
const LABEL_NAME = /[A-Za-z_][A-Za-z0-9_]*/y;
const WHOLE = /^[+-]?\d+$/;
const NUMBER = /^([+-]?((\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?|Inf)|NaN)$/;
const ESCAPED: Record<string, string> = { '\\': '\\', '"': '"', n: '\n' };

function nameAt(pattern: RegExp, line: string, at: number): string {
  pattern.lastIndex = at;
  const [name] = held(pattern.exec(line));
  within(name.length, MAX_METRICS_NAME);
  return name;
}

/** The label value that starts at `at`, after its opening quote, and where its closing quote is. */
function labelValue(line: string, at: number): [string, number] {
  let value = '';
  for (let i = at; i < line.length; i += 1) {
    let next = line.charAt(i);
    if (next === '"') return [value, i];
    if (next === '\\') {
      i += 1;
      const after = line.charAt(i);
      next = held(Object.hasOwn(ESCAPED, after) ? ESCAPED[after] : undefined);
    }
    value += next;
    within(value.length, MAX_METRICS_LABEL_VALUE);
  }
  throw new Refused('malformed');
}

function sampleOf(line: string): MetricSample {
  const name = nameAt(METRIC_NAME, line, 0);
  const labels = new Map<string, string>();
  let at = name.length;
  if (line[at] === '{') {
    do {
      const label = nameAt(LABEL_NAME, line, at + 1);
      at += 1 + label.length;
      if (!line.startsWith('="', at) || labels.has(label)) throw new Refused('malformed');
      const [value, end] = labelValue(line, at + 2);
      labels.set(label, value);
      within(labels.size, MAX_METRICS_LABELS);
      at = end + 1;
    } while (line[at] === ',');
    if (line[at] !== '}') throw new Refused('malformed');
    at += 1;
  }
  if (line[at] !== ' ') throw new Refused('malformed');
  const value = line.slice(at + 1);
  within(value.length, MAX_METRICS_VALUE);
  if (!NUMBER.test(value)) throw new Refused('malformed');
  return WHOLE.test(value)
    ? { name, labels, value, integer: BigInt(value) }
    : { name, labels, value };
}

function parsed(text: string): Metrics {
  // No UTF-16 unit takes less than one byte, so a longer string is not worth encoding.
  within(text.length, MAX_METRICS_BYTES);
  within(new TextEncoder().encode(text).length, MAX_METRICS_BYTES);
  // Every line the server writes is ended, so anything else is a cut answer.
  if (!text.endsWith('\n')) throw new Refused('malformed');
  const lines = text.slice(0, -1).split('\n');
  within(lines.length, MAX_METRICS_LINES);

  const samples: MetricSample[] = [];
  const unavailable: (SeriesMark & { reason: string })[] = [];
  const partial: SeriesMark[] = [];
  const ages = new Map<string, number>();
  const seen = new Set<string>();
  const reasoned = new Set<string>();
  for (const line of lines) {
    if (line === '' || line.startsWith('#')) continue;
    const sample = sampleOf(line);
    within(seen.size + 1, MAX_METRICS_SAMPLES);
    const series = JSON.stringify([sample.name, [...sample.labels].sort()]);
    if (seen.has(series)) throw new Refused('malformed');
    seen.add(series);
    const label = (name: string) => held(sample.labels.get(name));
    const mark = () => {
      if (sample.value !== '1') throw new Refused('malformed');
      return { metric: label('metric'), series: label('series') };
    };
    if (sample.name === 'store_metric_unavailable') {
      const found = mark();
      // Two series that differ in their reason would otherwise give one series two reasons.
      const key = JSON.stringify([found.metric, found.series]);
      if (reasoned.has(key)) throw new Refused('malformed');
      reasoned.add(key);
      unavailable.push({ ...found, reason: label('reason') });
    } else if (sample.name === 'store_metric_partial') {
      partial.push(mark());
    } else if (sample.name === 'store_sample_age_seconds') {
      const seconds = Number(sample.value);
      const group = label('group');
      // Two series that differ in another label would otherwise give one group two ages.
      if (!Number.isFinite(seconds) || seconds < 0 || ages.has(group)) {
        throw new Refused('malformed');
      }
      ages.set(group, seconds);
    } else {
      samples.push(sample);
    }
  }
  return { kind: 'read', samples, unavailable, partial, ages };
}

/** Reads the whole text or none of it. Unknown metrics, labels and reasons are taken as they are. */
export function parseMetrics(text: string): MetricsText {
  try {
    return parsed(text);
  } catch (error) {
    if (error instanceof Refused) return { kind: error.kind };
    throw error;
  }
}
