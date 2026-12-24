import type { RunEnd, RunResult } from '@grax/client';
import type { Cell } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { linesOf, shown, words } from '../show.ts';

const map = new Map<string, Cell>([['a', { type: 'int', value: 1 }]]);

describe('a value', () => {
  it.each<[Cell, string]>([
    [null, 'null'],
    ['null', '"null"'],
    ['', '""'],
    [true, 'true'],
    [false, 'false'],
    ['a  "b"\n', '"a  \\"b\\"\\n"'],
    [
      '\u007f\u00a0\u200b\u2028\u202e\u{e0001}\u3164',
      '"\\u007f\\u00a0\\u200b\\u2028\\u202e\\udb40\\udc01\\u3164"',
    ],
    [{ type: 'int', value: 0 }, '0'],
    [{ type: 'int', value: -9223372036854775808n }, '-9223372036854775808'],
    [{ type: 'float', text: '1.0' }, '1.0'],
    [{ type: 'float', text: '-0' }, '-0'],
    [
      { type: 'float', text: '0.1000000000000000055511151231257827' },
      '0.1000000000000000055511151231257827',
    ],
    [{ type: 'float', text: 'nan' }, 'nan'],
    [{ type: 'bytes', value: new Uint8Array([0, 15, 255]) }, 'bytes[hex:000fff]'],
    [{ type: 'bytes', value: new Uint8Array() }, 'bytes[hex:]'],
    [[], '[]'],
    [['a', [null]], '["a",[null]]'],
    [{ type: 'map', entries: new Map() }, 'map[]'],
    [{ type: 'map', entries: map }, 'map[["a",1]]'],
    [
      { type: 'node', db: 'd', id: '7', labels: ['L', 'M'], props: map },
      'node{db:"d",id:"7",labels:["L","M"],props:[["a",1]]}',
    ],
    [
      { type: 'edge', db: 'd', id: '7', relationshipType: 'T', src: '1', dst: '2', props: map },
      'edge{db:"d",id:"7",type:"T",src:"1",dst:"2",props:[["a",1]]}',
    ],
    [
      { type: 'path', db: 'd', nodes: ['1', '2'], edges: ['3'] },
      'path{db:"d",nodes:["1","2"],edges:["3"]}',
    ],
  ])('is written %#', (cell, text) => {
    expect(shown(cell)).toBe(text);
  });
});

const answer = (body: object, rowsDropped = 0) => ({
  kind: 'response',
  response: { body },
  rowsDropped,
  state: 'complete',
});
const stream = (kind: string, body: { kind: string; [name: string]: unknown }) => ({
  kind,
  end: { body },
  state: body.kind === 'clean' && kind === 'stream' ? 'complete' : 'failed',
});
const reason = { kind: 'reason', reason: 'deadline' };
const error = { kind: 'error', code: 'INTERNAL' };
const refused = (partialPlan: object | null) => ({
  kind: 'refused',
  error: { code: 'SYNTAX_ERROR', partialPlan },
});

describe('the end of a run', () => {
  it.each<[object, string]>([
    [answer({ kind: 'rows' }), 'complete'],
    [answer({ kind: 'write' }), 'complete'],
    [answer({ kind: 'rows' }, 2), 'complete, 2 more rows not shown'],
    [
      { kind: 'cut', limit: 'rows', rows: 10000, bytes: 280054, state: 'cut' },
      'cut at the row limit, rows shown are not all: 10000 rows in 280054 bytes',
    ],
    [
      { kind: 'cut', limit: 'bytes', rows: 49, bytes: 51380278, state: 'cut' },
      'cut at the byte limit, rows shown are not all: 49 rows in 51380278 bytes',
    ],
    [
      answer({ kind: 'ddl', jobId: 1, indexId: 2, generation: 3, state: 'building' }),
      'complete: index job 1, index 2, generation 3, building',
    ],
    [answer({ kind: 'plan' }), 'complete: a plan, which this page does not show'],
    [answer({ kind: 'committed' }), 'complete: committed'],
    [stream('stream', { kind: 'clean' }), 'complete'],
    [stream('stream', reason), 'ended early, rows shown may not be all: deadline'],
    [stream('stream', error), 'failed, rows shown may not be all: INTERNAL'],
    [stream('terminal', reason), 'ended early, no rows came: deadline'],
    [stream('terminal', error), 'failed, no rows came: INTERNAL'],
    // The client takes no such end; were one to come, it is not a whole answer.
    [stream('terminal', { kind: 'clean' }), 'failed, no rows came: terminal'],
    [refused(null), 'refused: SYNTAX_ERROR'],
    [refused({}), 'refused: SYNTAX_ERROR, with a partial plan, which this page does not show'],
    [{ kind: 'failure', failure: 'network' }, 'failed, any rows shown may not be all: network'],
    [
      { kind: 'version-mismatch', source: 'refusal' },
      'failed, any rows shown may not be all: version-mismatch (refusal)',
    ],
    [
      { kind: 'failure', failure: 'stopped', state: 'stopped' },
      'stopped, any rows shown may not be all',
    ],
    [
      { ...stream('stream', { kind: 'error', code: 'CANCELLED' }), state: 'stopped' },
      'ended early, rows shown may not be all: CANCELLED',
    ],
    [
      { ...stream('terminal', { kind: 'error', code: 'CANCELLED' }), state: 'stopped' },
      'ended early, no rows came: CANCELLED',
    ],
    [
      { ...stream('stream', { kind: 'error', code: 'DEADLINE_EXCEEDED' }), state: 'deadline' },
      'ended early, rows shown may not be all: DEADLINE_EXCEEDED',
    ],
    [
      { ...stream('terminal', { kind: 'error', code: 'DEADLINE_EXCEEDED' }), state: 'deadline' },
      'ended early, no rows came: DEADLINE_EXCEEDED',
    ],
  ])('is told %#', (end, text) => {
    expect(words(end as RunResult)).toBe(text);
  });

  const unsure = (end: object, text?: string) =>
    words({ ...end, state: 'unknown', ...(text && { text }) } as unknown as RunResult);
  const sure = 'unknown, the statement may have run';
  it.each<[object, string]>([
    [stream('terminal', { kind: 'reason', reason: 'commit_critical' }), 'commit_critical'],
    [stream('terminal', error), 'INTERNAL'],
    [refused(null), 'SYNTAX_ERROR'],
    [refused({}), 'SYNTAX_ERROR, with a partial plan, which this page does not show'],
    [{ kind: 'failure', failure: 'network' }, 'network, any rows shown may not be all'],
    [{ kind: 'failure', failure: 'stopped' }, 'stopped, any rows shown may not be all'],
    [{ kind: 'failure', failure: 'overdue' }, 'overdue, any rows shown may not be all'],
    [
      { kind: 'version-mismatch', source: 'answer' },
      'version-mismatch (answer), any rows shown may not be all',
    ],
  ])('says of an unknown outcome what is known, and no more %#', (end, detail) => {
    expect(unsure(end)).toBe(`${sure}: ${detail}`);
  });

  it('says of an unknown outcome the words that came with it', () => {
    const end = stream('terminal', { kind: 'error', code: 'INVALID_ARGUMENT' });
    expect(unsure(end, 'the statement was refused or may already have run')).toBe(
      'unknown, the statement was refused or may already have run: INVALID_ARGUMENT',
    );
  });

  it('adds the lines of an answer that came in one document, and of no other', () => {
    for (const kind of ['rows', 'write']) {
      const body = { kind, columns: ['n'], rows: [['x']] };
      expect(linesOf(answer(body) as unknown as RunEnd)).toEqual([['"n"'], ['"x"']]);
    }
    expect(linesOf(answer({ kind: 'committed' }) as unknown as RunEnd)).toEqual([]);
    expect(linesOf(stream('stream', { kind: 'clean' }) as unknown as RunEnd)).toEqual([]);
  });
});
