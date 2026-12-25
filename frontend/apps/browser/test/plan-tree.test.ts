import { decodeResponse, type Plan } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import { duration, planTree } from '../src/format/plan-tree.ts';

/** A plan as the page gets it, from the text of its segments. */
function plan(segments: string): Plan {
  const text = `{"format_version":2,"handle":"AAAAAAAAAAAAAAAAAAAAAA","effective_deadline":null,"body":{"kind":"plan","plan":{"segments":[${segments}]}}}`;
  const { body } = decodeResponse(text);
  if (body.kind !== 'plan') throw new Error(body.kind);
  return body.plan;
}

const node = (id: string, name: string, more = '', children = '', args = '') =>
  `{"id":${id},"name":"${name}","args":[${args}],"children":[${children}]${more}}`;
const profile = (rows: string, work: string, time: string) =>
  `,"profile":{"rows":${rows},"work":${work},"time_coarse":"${time}"}`;

describe('a time', () => {
  it.each([
    ['0', '0 ns'],
    ['1', '1 ns'],
    ['458', '458 ns'],
    ['999', '999 ns'],
    ['1000', '1 µs'],
    ['1001', '1.001 µs'],
    ['1010', '1.01 µs'],
    ['17000', '17 µs'],
    ['294750', '294.75 µs'],
    ['999999', '999.999 µs'],
    ['1000000', '1 ms'],
    ['1000001', '1.000001 ms'],
    ['999999999', '999.999999 ms'],
    ['1000000000', '1 s'],
    ['1000000001', '1.000000001 s'],
    ['90500000000', '90.5 s'],
    ['3600000000000', '3600 s'],
    // Beyond what a `Number` or a `u64` holds.
    ['9007199254740993', '9007199.254740993 s'],
    ['18446744073709551617', '18446744073.709551617 s'],
    ['340282366920938463463374607431768211455', '340282366920938463463374607431.768211455 s'],
  ])('of %s ns is spelled in full as %s', (nanos, spelled) => {
    expect(duration(nanos)).toBe(spelled);
  });
});

describe('a plan tree', () => {
  it('has the operators, their arguments and their children, in order', () => {
    const args = '{"name":"label","value":"LabelId(1)"},{"name":"label","value":""}';
    const children = [node('1', 'Expand', '', node('2', 'Scan', '', '', args)), node('3', 'Unit')];
    expect(planTree(plan(node('0', 'Projection', '', children.join())))).toEqual([
      {
        id: '0',
        name: 'Projection',
        args: [],
        profile: null,
        children: [
          {
            id: '1',
            name: 'Expand',
            args: [],
            profile: null,
            children: [
              {
                id: '2',
                name: 'Scan',
                args: [
                  { name: 'label', value: 'LabelId(1)' },
                  { name: 'label', value: '' },
                ],
                profile: null,
                children: [],
              },
            ],
          },
          { id: '3', name: 'Unit', args: [], profile: null, children: [] },
        ],
      },
    ]);
  });

  it('has one root for each segment, and none for no segment', () => {
    const roots = planTree(plan(`${node('0', 'Create')},${node('1', 'Projection')}`));
    expect(roots.map(({ name }) => name)).toEqual(['Create', 'Projection']);
    expect(planTree(plan(''))).toEqual([]);
  });

  it('has the figures of each profiled operator, exactly', () => {
    const max = '18446744073709551615';
    const child = node('9007199254740993', 'Unit', profile('1', '0', '458'));
    const [root] = planTree(
      plan(node(max, 'Create', profile(max, '9007199254740993', '18446744073709551617'), child)),
    );
    expect(root?.id).toBe(max);
    expect(root?.profile).toEqual({
      rows: max,
      work: '9007199254740993',
      time: '18446744073.709551617 s',
    });
    expect(root?.children[0]?.id).toBe('9007199254740993');
    expect(root?.children[0]?.profile).toEqual({ rows: '1', work: '0', time: '458 ns' });
  });

  it('hands over names and arguments as they are', () => {
    const hostile = '<img src=x>\u202e\u0000';
    const json = JSON.stringify(hostile).slice(1, -1);
    const arg = `{"name":"${json}","value":"${json}"}`;
    const [root] = planTree(plan(node('0', json, '', '', arg)));
    expect(root?.name).toBe(hostile);
    expect(root?.args).toEqual([{ name: hostile, value: hostile }]);
  });
});
