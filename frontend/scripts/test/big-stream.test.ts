import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import {
  bigStream,
  CASES,
  covered,
  mostWaiting,
  openReport,
  overLimits,
  refuseBenchmark,
  SMALL_BYTES,
} from '../../e2e/big-stream.ts';

const HANDLE = 'ABEiM0RVZneImaq7zN3u_w';

describe('the measured stream', () => {
  it('is exactly as long as asked, with legal rows and what they come to', () => {
    const { answer, expected } = bigStream(7, 20_000);
    const body = answer(HANDLE);
    expect(body).toHaveLength(20_000);
    const lines = body.toString().split('\n').slice(0, -1);
    expect(lines).toHaveLength(9);
    const rows = lines.slice(1, -1).map((line) => JSON.parse(line).values as unknown[]);
    expect(rows.map(([at]) => at)).toEqual([0, 1, 2, 3, 4, 5, 6]);
    expect(expected).toMatchObject({
      rows: 7,
      bytes: lines.slice(0, -1).map((line) => Buffer.byteLength(`${line}\n`)),
      lengths: rows.map(([, text]) => (text as string).length),
    });
    expect(expected.columns).toEqual(JSON.parse(lines[0] ?? '').columns);
    // The lists hold the integers from nought on, each row's its own run of them.
    const items = rows.flatMap(([, , list]) => list as number[]);
    expect(items).toEqual([...items.keys()]);
    expect(lines.at(-1)).toContain(`"handle":"${HANDLE}"`);
  });

  it.each<[unknown, unknown, number]>([
    [4_999.9, 200, 0],
    [0, 0, 0],
    [5_000, 200, 1],
    [4_999.9, 200.1, 1],
    [Number.NaN, Number.NaN, 2],
    [null, null, 2],
    [-1, -1, 2],
    [Number.NEGATIVE_INFINITY, Number.NEGATIVE_INFINITY, 2],
    [Number.POSITIVE_INFINITY, Number.POSITIVE_INFINITY, 2],
    ['1', '1', 2],
    [undefined, undefined, 2],
  ])(
    'is within its limits, or not: %s ms with a task of %s ms',
    (settleMs, longestTaskMs, over) => {
      expect(overLimits({ settleMs, longestTaskMs })).toHaveLength(over);
    },
  );

  it.each<[string, [number, number][], boolean]>([
    ['over all of it', [[99, 253]], true],
    ['within the slack of the clocks', [[102, 247]], true],
    ['begun too late', [[103, 300]], false],
    ['ended too early', [[99, 248]], false],
    ['elsewhere, however long', [[400, 500]], false],
  ])('takes a task for the planted one only if it is %s', (_, tasks, is) => {
    expect(covered(tasks, [100, 350])).toBe(is);
  });

  it('measures 9,999 rows in 50 MiB, and reads no more than 2 MiB unasked', () => {
    expect(CASES.map(({ size, rows, bytes, tag }) => [size, rows, bytes, tag])).toEqual([
      ['small', 399, 2_097_152, []],
      ['full', 9_999, 52_428_800, ['@full-size']],
    ]);
    expect(SMALL_BYTES).toBe(2_097_152);
  });

  it.each<[string, number, string | undefined, boolean]>([
    ['small', 2_097_152, undefined, false],
    ['small', 2_097_153, undefined, true],
    ['small', 2_097_153, '0', true],
    ['small', 2_097_153, '1', false],
    ['small', Number.NaN, undefined, true],
    ['full', 1, undefined, true],
    ['full', 1, '1', false],
  ])(
    'refuses the %s case of %d bytes with the allowance %s: %s',
    (size, bytes, allowed, refused) => {
      const run = () => refuseBenchmark(size, bytes, allowed);
      if (refused) expect(run).toThrow('is a benchmark');
      else expect(run).not.toThrow();
    },
  );

  it('reports a run as incomplete until it has ended, and as asserted only after all', () => {
    const results = fileURLToPath(
      new URL('../../../target/frontend/test-results/', import.meta.url),
    );
    mkdirSync(results, { recursive: true });
    const folder = mkdtempSync(join(results, 'report-'));
    const path = join(folder, 'deeper/report.json');
    const read = () => JSON.parse(readFileSync(path, 'utf8'));
    try {
      for (const [asserted, state] of [
        [true, 'asserted'],
        [false, 'failed'],
      ] as const) {
        const report = openReport(path);
        expect(read()).toMatchObject({ state: 'incomplete', startedAt: expect.any(String) });
        report.add({ settleMs: 1 });
        if (asserted) report.asserted();
        expect(read()).toMatchObject({ state: 'incomplete', settleMs: 1 });
        report.close();
        expect(read().state).toBe(state);
      }
    } finally {
      rmSync(folder, { recursive: true });
    }
  });

  it('counts the messages posted and not yet begun', () => {
    expect(mostWaiting([])).toBe(0);
    expect(
      mostWaiting([
        [1, 9],
        [2, 9],
        [9, 10],
      ]),
    ).toBe(2);
  });
});
