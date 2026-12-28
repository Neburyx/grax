import { describe, expect, it } from 'vitest';
import {
  MAX_METRICS_BYTES,
  MAX_METRICS_LABEL_VALUE,
  MAX_METRICS_LABELS,
  MAX_METRICS_LINES,
  MAX_METRICS_NAME,
  MAX_METRICS_SAMPLES,
  MAX_METRICS_VALUE,
  type Metrics,
  parseMetrics,
  readSeries,
  seriesKey,
} from '../src/metrics.ts';

function read(text: string): Metrics {
  const found = parseMetrics(text);
  if (found.kind !== 'read') throw new Error(found.kind);
  return found;
}

const header = (name: string, help: string, type = 'gauge') =>
  `# HELP ${name} ${help}\n# TYPE ${name} ${type}\n`;

/**
 * A scrape as the server writes it: each metric's header then its samples, and after them the
 * series that describe the others. A shortened catalogue, with one series of each kind.
 */
const SCRAPE = [
  header('store_engine_info', 'The storage engine.'),
  'store_engine_info{engine="rocksdb"} 1\n',
  header('store_write_stalls_total', 'Write stalls since open.', 'counter'),
  'store_write_stalls_total{kind="delay"} 113\n',
  'store_write_stalls_total{kind="stop"} 0\n',
  header('store_level_files', 'Table files at each level.'),
  'store_level_files{level="0"} 200\n',
  header('store_snapshots', 'Snapshots held.'),
  header('store_wal_bytes', 'Bytes of the write-ahead log.'),
  header('store_physical_bytes', 'Bytes of the store directory.'),
  'store_physical_bytes 7\n',
  header('store_disk_free_bytes', 'Bytes free on the disk.'),
  'store_disk_free_bytes 18446744073709551615\n',
  header('store_sample_age_seconds', 'Seconds since the group was last observed.'),
  'store_sample_age_seconds{group="engine"} 12.500\n',
  'store_sample_age_seconds{group="files"} 0.000\n',
  header('store_metric_unavailable', '1 for a series with no value now.'),
  'store_metric_unavailable{metric="store_snapshots",series="",reason="timed_out"} 1\n',
  'store_metric_unavailable{metric="store_wal_bytes",series="",reason="read_failed"} 1\n',
  'store_metric_unavailable{metric="store_level_files",series="level=1",reason="not_sampled"} 1\n',
  header('store_metric_partial', '1 for a series whose value leaves something uncounted.'),
  'store_metric_partial{metric="store_physical_bytes",series=""} 1\n',
  header('store_signal_unimplemented', '1 for a signal that is not published at all.'),
  'store_signal_unimplemented{signal="process_resident_memory"} 1\n',
].join('');

describe('a scrape of the server', () => {
  const found = read(SCRAPE);

  it('gives every series that is not about another as a sample', () => {
    expect(
      found.samples.map(({ name, labels, value }) => [name, seriesKey(labels), value]),
    ).toEqual([
      ['store_engine_info', 'engine=rocksdb', '1'],
      ['store_write_stalls_total', 'kind=delay', '113'],
      ['store_write_stalls_total', 'kind=stop', '0'],
      ['store_level_files', 'level=0', '200'],
      ['store_physical_bytes', '', '7'],
      ['store_disk_free_bytes', '', '18446744073709551615'],
      ['store_signal_unimplemented', 'signal=process_resident_memory', '1'],
    ]);
  });

  it('keeps the unavailable series with their reasons', () => {
    expect(found.unavailable).toEqual([
      { metric: 'store_snapshots', series: '', reason: 'timed_out' },
      { metric: 'store_wal_bytes', series: '', reason: 'read_failed' },
      { metric: 'store_level_files', series: 'level=1', reason: 'not_sampled' },
    ]);
    expect(readSeries(found, 'store_snapshots')).toEqual({
      kind: 'unavailable',
      reason: 'timed_out',
    });
    expect(readSeries(found, 'store_level_files', 'level=1')).toEqual({
      kind: 'unavailable',
      reason: 'not_sampled',
    });
  });

  it('never reads a series that is not there as zero', () => {
    expect(readSeries(found, 'store_sst_count')).toEqual({ kind: 'absent' });
    expect(readSeries(found, 'store_level_files', 'level=2')).toEqual({ kind: 'absent' });
    expect(readSeries(found, 'store_level_files')).toEqual({ kind: 'absent' });
    expect(found.samples.some(({ name }) => name === 'store_wal_bytes')).toBe(false);
  });

  it('keeps a zero that was read', () => {
    expect(readSeries(found, 'store_write_stalls_total', 'kind=stop')).toMatchObject({
      kind: 'value',
      sample: { value: '0', integer: 0n },
      partial: false,
    });
  });

  it('keeps the partial mark', () => {
    expect(found.partial).toEqual([{ metric: 'store_physical_bytes', series: '' }]);
    expect(readSeries(found, 'store_physical_bytes')).toMatchObject({
      kind: 'value',
      partial: true,
    });
    expect(readSeries(found, 'store_disk_free_bytes')).toMatchObject({ partial: false });
  });

  it('keeps the age of each group', () => {
    expect([...found.ages]).toEqual([
      ['engine', 12.5],
      ['files', 0],
    ]);
  });

  it('keeps a whole number exact', () => {
    expect(readSeries(found, 'store_disk_free_bytes')).toMatchObject({
      sample: { value: '18446744073709551615', integer: 18446744073709551615n },
    });
  });

  it('has no age for a group never observed', () => {
    const fresh = read(
      'store_metric_unavailable{metric="store_snapshots",series="",reason="not_sampled"} 1\n',
    );
    expect(fresh.ages.size).toBe(0);
    expect(fresh.samples).toEqual([]);
  });
});

describe('what the reader does not know', () => {
  it('takes unknown metrics, labels, reasons and groups', () => {
    const found = read(
      [
        'grax:next_thing{colour="red",__proto__="x",constructor="y"} 4\n',
        'store_metric_unavailable{metric="grax_other",series="a=1,b=2",reason="on_holiday"} 1\n',
        'store_sample_age_seconds{group="later"} 3.000\n',
      ].join(''),
    );
    expect([...(found.samples[0]?.labels ?? [])]).toEqual([
      ['colour', 'red'],
      ['__proto__', 'x'],
      ['constructor', 'y'],
    ]);
    expect(readSeries(found, 'grax_other', 'a=1,b=2')).toEqual({
      kind: 'unavailable',
      reason: 'on_holiday',
    });
    expect(found.ages.get('later')).toBe(3);
  });

  it('keeps a value that is no whole number as its text only', () => {
    for (const value of ['1.5', '-2.5e3', 'NaN', '+Inf', '-Inf', '1e400']) {
      const [sample] = read(`m ${value}\n`).samples;
      expect(sample).toEqual({ name: 'm', labels: new Map(), value });
    }
    expect(read('m -9007199254740993\n').samples[0]?.integer).toBe(-9007199254740993n);
  });

  it('writes a series key in name order', () => {
    const [sample] = read('m{z="1",a="2"} 3\n').samples;
    expect(seriesKey(sample?.labels ?? new Map())).toBe('a=2,z=1');
  });

  it('says unavailable for a series given both a value and a reason', () => {
    const found = read(
      'm 5\nstore_metric_unavailable{metric="m",series="",reason="read_failed"} 1\n',
    );
    expect(readSeries(found, 'm')).toEqual({ kind: 'unavailable', reason: 'read_failed' });
  });
});

describe('label values', () => {
  it('reads the three escapes and keeps what only looks like the end of a value', () => {
    const [sample, next] = read('m{a="x\\ny\\"} 9",b="\\\\n",c="p,q=r}"} 2\nn 1\n').samples;
    expect([...(sample?.labels ?? [])]).toEqual([
      ['a', 'x\ny"} 9'],
      ['b', '\\n'],
      ['c', 'p,q=r}'],
    ]);
    expect(sample?.value).toBe('2');
    expect(next?.name).toBe('n');
  });
});

describe('text that is not the format', () => {
  it.each([
    ['nothing', ''],
    ['a cut last line', 'm 12'],
    ['a cut line after whole ones', 'm 1\nn 12'],
    ['a page of another kind', '<!doctype html>\n'],
    ['no value', 'm\n'],
    ['an empty value', 'm \n'],
    ['a word for a value', 'm many\n'],
    ['a hexadecimal value', 'm 0x10\n'],
    ['two spaces', 'm  1\n'],
    ['a timestamp', 'm 1 1700000000\n'],
    ['a carriage return', 'm 1\r\n'],
    ['a name that starts with a digit', '1m 1\n'],
    ['empty braces', 'm{} 1\n'],
    ['a trailing comma', 'm{a="1",} 1\n'],
    ['an unquoted label', 'm{a=1} 1\n'],
    ['an unclosed label value', 'm{a="1} 1\n'],
    ['an unclosed set of labels', 'm{a="1" 1\n'],
    ['a raw newline in a label value', 'm{a="x\ny"} 1\n'],
    ['an unknown escape', 'm{a="\\t"} 1\n'],
    ['a label twice', 'm{a="1",a="2"} 1\n'],
    ['a series twice', 'm{a="1",b="2"} 1\nm{b="2",a="1"} 2\n'],
    ['an unavailable series with no reason', 'store_metric_unavailable{metric="m",series=""} 1\n'],
    [
      'an unavailable series with no series label',
      'store_metric_unavailable{metric="m",reason="r"} 1\n',
    ],
    ['a partial mark with no metric', 'store_metric_partial{series=""} 1\n'],
    ['a flag other than one', 'store_metric_partial{metric="m",series=""} 0\n'],
    ['an age with no group', 'store_sample_age_seconds 1\n'],
    ['a negative age', 'store_sample_age_seconds{group="g"} -1\n'],
    ['an endless age', 'store_sample_age_seconds{group="g"} +Inf\n'],
    [
      'a group with two ages',
      'store_sample_age_seconds{group="g"} 1\nstore_sample_age_seconds{group="g",x="y"} 2\n',
    ],
    [
      'a series with two reasons',
      'store_metric_unavailable{metric="m",series="",reason="a"} 1\nstore_metric_unavailable{metric="m",series="",reason="b"} 1\n',
    ],
  ])('refuses %s', (_, text) => {
    expect(parseMetrics(text)).toEqual({ kind: 'malformed' });
  });

  it('passes over comments and blank lines', () => {
    expect(read('# a comment\n\n# EOF\n').samples).toEqual([]);
  });
});

describe('bounds', () => {
  const tooLarge = { kind: 'too-large' };
  const many = (count: number) => Array.from({ length: count }, (_, at) => `m${at} 1\n`).join('');
  const labels = (count: number) =>
    Array.from({ length: count }, (_, at) => `l${at}="v"`).join(',');

  it.each([
    ['samples', MAX_METRICS_SAMPLES, many],
    ['lines', MAX_METRICS_LINES, (count: number) => '\n'.repeat(count)],
    ['name characters', MAX_METRICS_NAME, (count: number) => `${'n'.repeat(count)} 1\n`],
    [
      'label name characters',
      MAX_METRICS_NAME,
      (count: number) => `m{${'n'.repeat(count)}=""} 1\n`,
    ],
    ['labels', MAX_METRICS_LABELS, (count: number) => `m{${labels(count)}} 1\n`],
    [
      'label value characters',
      MAX_METRICS_LABEL_VALUE,
      (count: number) => `m{a="${'v'.repeat(count)}"} 1\n`,
    ],
    ['value characters', MAX_METRICS_VALUE, (count: number) => `m ${'9'.repeat(count)}\n`],
  ])('takes %s up to %i and no more', (_, most, text) => {
    expect(parseMetrics(text(most)).kind).toBe('read');
    expect(parseMetrics(text(most + 1))).toEqual(tooLarge);
  });

  it('counts the series that describe others among the samples', () => {
    const described = Array.from(
      { length: 10 },
      (_, at) => `store_metric_unavailable{metric="u${at}",series="",reason="r"} 1\n`,
    ).join('');
    const most = MAX_METRICS_SAMPLES - 10;
    expect(parseMetrics(many(most) + described).kind).toBe('read');
    expect(parseMetrics(many(most + 1) + described)).toEqual(tooLarge);
    expect(parseMetrics(described + many(most + 1))).toEqual(tooLarge);
  });

  /** A comment of `bytes` bytes in all, in characters of `width` bytes. */
  const sized = (bytes: number, character: string, width: number) => {
    const inner = bytes - 2;
    return `#${'a'.repeat(inner % width)}${character.repeat(Math.floor(inner / width))}\n`;
  };

  it.each([
    ['one byte each', 'a', 1],
    ['three bytes each', '€', 3],
  ])('takes a mebibyte of characters of %s and not a byte more', (_, character, width) => {
    const full = sized(MAX_METRICS_BYTES, character, width);
    expect(new TextEncoder().encode(full)).toHaveLength(MAX_METRICS_BYTES);
    expect(parseMetrics(full).kind).toBe('read');
    expect(parseMetrics(sized(MAX_METRICS_BYTES + 1, character, width))).toEqual(tooLarge);
  });
});
