/** A large answer made for measuring, what reading it must come to, the limits and the report. */
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { FULL_SIZE_ALLOWED } from '../scripts/checks.ts';

const TEXT = 'é€😀 "q" ';
const LIST = 64;
/** An answer of up to this many bytes is read in any run; reading a larger one is a benchmark. */
export const SMALL_BYTES = 2 * 1024 * 1024;
/** The full case by its name too, so that no change of the bound above lets it off. */
export const isBenchmark = (size: string, bytes: number) =>
  size === 'full' || !(bytes <= SMALL_BYTES);

export const CASES = [
  { size: 'small', rows: 399, bytes: SMALL_BYTES, tag: [] as string[] },
  { size: 'full', rows: 9_999, bytes: 50 * 1024 * 1024, tag: ['@full-size'] },
];

/** Not to run by the way, and not to pass as left out. */
export function refuseBenchmark(size: string, bytes: number, allowed: string | undefined) {
  if (isBenchmark(size, bytes) && allowed !== '1') {
    throw new Error(
      `the full-size case is a benchmark: once it is allowed, set ${FULL_SIZE_ALLOWED}=1`,
    );
  }
}
/** The cells that are the same in every row: as sent, and as the page writes them. */
const FIXED: [sent: string, shown: string][] = [
  ['{"$grax":"int","v":"-9223372036854775808"}', '-9223372036854775808'],
  ['985.6906946328695', '985.6906946328695'],
  ['{"$grax":"f64","v":"-0"}', '-0'],
  ['{"$grax":"f64","v":"nan"}', 'nan'],
  ['true', 'true'],
  ['null', 'null'],
  ['{"$grax":"bytes","v":"AAEC/w=="}', 'bytes[hex:000102ff]'],
  ['{"k":[1.0,{}]}', 'map[["k",[1.0,map[]]]]'],
];

/** A row's number, its text, a list of numbers of its own, and the fixed cells. */
function cells(at: number, pad: number): [sent: string, shown: string][] {
  const text = JSON.stringify(TEXT + 'x'.repeat(pad));
  const list = `[${Array.from({ length: LIST }, (_, k) => at * LIST + k).join()}]`;
  return [[`${at}`, `${at}`], [text, text], [list, list], ...FIXED];
}

const line = (at: number, pad: number) =>
  `{"kind":"row","values":[${cells(at, pad)
    .map(([sent]) => sent)
    .join()}]}\n`;

/** A header, `rows` rows and a clean terminal, together exactly `total` bytes. */
export function bigStream(rows: number, total: number) {
  const names = Array.from(cells(0, 0).keys(), (at) => `"c${at}"`);
  const header = `{"kind":"header","format_version":2,"columns":[${names.join()}]}\n`;
  const terminal = (handle: string) =>
    `{"kind":"terminal","format_version":2,"handle":"${handle}","body":{"kind":"clean","stats":{"rows_returned":${rows}}}}\n`;
  const room = total - Buffer.byteLength(header) - terminal('A'.repeat(22)).length;
  const each = Math.floor(room / rows);
  const pads = Array.from({ length: rows }, (_, at) => {
    const size = at < rows - 1 ? each : room - each * (rows - 1);
    return size - Buffer.byteLength(line(at, 0));
  });
  const before = Buffer.from(header + pads.map((pad, at) => line(at, pad)).join(''));
  const shown = (at: number) => cells(at, pads[at] ?? 0).map(([, written]) => written);
  return {
    /** The whole answer to the request of this handle. */
    answer: (handle: string) => Buffer.concat([before, Buffer.from(terminal(handle))]),
    /** What the page's count of it must be. */
    expected: {
      columns: cells(0, 0).map((_, at) => `c${at}`),
      rows,
      // Of the header and then of each row, newlines included.
      bytes: [header, ...pads.map((pad, at) => line(at, pad))].map((each) =>
        Buffer.byteLength(each),
      ),
      lengths: pads.map((pad) => TEXT.length + pad),
      first: shown(0),
      last: shown(rows - 1),
      fault: null,
    },
  };
}

/** Settled in under this, and no task of the page's main thread longer than the other. */
const SETTLE_MS = 5_000;
const TASK_MS = 200;
/** The task planted to show that long tasks are recorded at all. */
export const PLANTED_MS = 250;

/**
 * A time or a length of time that a clock can have given, and within the limit. What is not finite
 * and not negative fails a comparison with nought or with a limit.
 */
const within = (figure: unknown, limit: (ms: number) => boolean) =>
  typeof figure === 'number' && figure >= 0 && limit(figure);

/** What is wrong with the figures of a run against the limits. */
export function overLimits({ settleMs, longestTaskMs }: Record<string, unknown>): string[] {
  return [
    ...(within(settleMs, (ms) => ms < SETTLE_MS) ? [] : [`settled after ${settleMs} ms`]),
    ...(within(longestTaskMs, (ms) => ms <= TASK_MS) ? [] : [`a task of ${longestTaskMs} ms`]),
  ];
}

/** What the clocks of a page may differ by. */
const SLACK_MS = 2;

/** Whether one of the long tasks, each a start and a length, holds all of `[from, to]`. */
export const covered = (tasks: [number, number][], [from, to]: [number, number]) =>
  tasks.some(([start, ms]) => start <= from + SLACK_MS && start + ms >= to - SLACK_MS);

/**
 * The record of a measured run: written as incomplete at once, and at the end as asserted if every
 * assertion of the case held, else as failed. Whether the test passed is the runner's to say.
 */
export function openReport(path: string) {
  const figures: Record<string, unknown> = {
    state: 'incomplete',
    startedAt: new Date().toISOString(),
  };
  const write = () => {
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, `${JSON.stringify(figures, null, 2)}\n`);
  };
  let asserted = false;
  write();
  return {
    add(more: object) {
      Object.assign(figures, more);
      write();
    },
    asserted() {
      asserted = true;
    },
    close() {
      figures.state = asserted ? 'asserted' : 'failed';
      write();
    },
  };
}

/** The greatest number of messages posted and not yet begun; each is when it was both. */
export function mostWaiting(messages: [posted: number, begun: number][]): number {
  const steps = messages.flatMap(([posted, begun]) => [
    [posted, 1],
    [begun, -1],
  ]) as [number, number][];
  // At one moment, what begins leaves before what is posted arrives.
  steps.sort(([a, one], [b, other]) => a - b || one - other);
  let now = 0;
  let most = 0;
  for (const [, step] of steps) {
    now += step;
    most = Math.max(most, now);
  }
  return most;
}
