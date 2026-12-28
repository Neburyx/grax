import { describe, expect, it } from 'vitest';
import type { Drawing } from '../src/graph.ts';
import { startLayout } from '../src/run.ts';

describe('an arrangement that a new run stopped', () => {
  it('is not taken up again by itself', () => {
    let made = 0;
    const arrangement = { positions: new Map(), iterations: 40, settled: false, interrupted: true };
    const halt = startLayout(
      { order: 3 } as Drawing,
      arrangement,
      () => {},
      () => {
        made++;
        throw new Error('none');
      },
    );
    expect([halt, made]).toEqual([null, 0]);
  });
});
