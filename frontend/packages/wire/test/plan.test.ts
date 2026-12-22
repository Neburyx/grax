import { describe, expect, it } from 'vitest';
import { decodeResponse } from '../src/index.ts';
import { type Change, OVER_U64, object, refuses, response, U64 } from './text.ts';

const U128 = '340282366920938463463374607431768211455';
const planned = (segments: string, change: Change = {}) =>
  response(object({ kind: '"plan"', plan: object({ segments, ...change }) }));
const node = (change: Change = {}) =>
  object({ id: '1', name: '"Scan"', args: '[]', children: '[]', ...change });
const profile = (change: Change = {}) =>
  object({ rows: '1', work: '0', time_coarse: '"5"', ...change });
const one = (change: Change = {}) => planned(`[${node(change)}]`);
const profiledBy = (change: Change) => one({ profile: profile(change) });
/** A chain whose root is at depth 0 and whose last child is at `depth`. */
const chain = (depth: number) => {
  const [open = '', close = ''] = node({ children: '[#]' }).split('#');
  return planned(`[${open.repeat(depth)}${node()}${close.repeat(depth)}]`);
};

const rootOf = (text: string) => {
  const { body } = decodeResponse(text);
  return body.kind === 'plan' ? body.plan.segments[0] : undefined;
};

describe('plan', () => {
  it('takes exactly its segments, none included', () => {
    expect(decodeResponse(planned('[]')).body).toEqual({ kind: 'plan', plan: { segments: [] } });
    refuses(planned('{}'), 'invalid-member');
    refuses(planned('[]', { extra: '1' }), 'unknown-member');
    refuses(response('{"kind":"plan","plan":{}}'), 'missing-member');
    refuses(response('{"kind":"plan","plan":[]}'), 'invalid-member');
    refuses(response('{"kind":"plan"}'), 'missing-member');
    refuses(response('{"kind":"plan","plan":{"segments":[]},"x":1}'), 'unknown-member');
  });

  it.each([
    ['the plan body', '"kind":"plan"'],
    ['the plan', '"segments":'],
    ['a node', '"id":1'],
    ['an argument', '"name":"a"'],
    ['a profile', '"work":0'],
  ])('refuses a repeated member in %s', (_, written) => {
    const text = one({ args: '[{"name":"a","value":"b"}]', profile: profile() });
    // The list of segments has no short spelling, so its name is repeated with an empty one.
    const again = written.endsWith(':') ? `${written}[],${written}` : `${written},${written}`;
    refuses(text.replace(written, again), 'duplicate-key');
  });

  it('takes a node with its arguments, profiled or not', () => {
    const args = '[{"value":"false","name":"distinct"},{"name":"","value":""}]';
    expect(rootOf(one({ args }))).toEqual({
      id: 1n,
      name: 'Scan',
      args: [
        { name: 'distinct', value: 'false' },
        { name: '', value: '' },
      ],
      children: [],
      profile: null,
    });
  });

  it('wants exactly the members of a node, and no null profile', () => {
    for (const name of ['id', 'name', 'args', 'children']) {
      refuses(one({ [name]: undefined }), 'missing-member');
    }
    refuses(one({ extra: '1' }), 'unknown-member');
    refuses(one({ profile: 'null' }), 'invalid-member');
    refuses(one({ name: '1' }), 'invalid-member');
    refuses(one({ args: '{}' }), 'invalid-member');
    refuses(one({ children: 'null' }), 'invalid-member');
    refuses(one({ children: '[1]' }), 'invalid-member');
  });

  it('wants exactly a name and a value in an argument', () => {
    refuses(one({ args: '[{"name":"a"}]' }), 'missing-member');
    refuses(one({ args: '[{"value":"a"}]' }), 'missing-member');
    refuses(one({ args: '[{"name":"a","value":"b","x":1}]' }), 'unknown-member');
    refuses(one({ args: '[{"name":"a","value":1}]' }), 'invalid-member');
    refuses(one({ args: '[["a","b"]]' }), 'invalid-member');
  });

  it('keeps ids and counters exact', () => {
    for (const written of ['0', '9007199254740993', U64]) {
      const value = BigInt(written);
      const text = one({ id: written, profile: profile({ rows: written, work: written }) });
      expect(rootOf(text)).toMatchObject({ id: value, profile: { rows: value, work: value } });
    }
    for (const bad of [OVER_U64, '-1', '-0', '1.0', '1e3', '"1"']) {
      refuses(one({ id: bad }), 'invalid-member');
      refuses(profiledBy({ rows: bad }), 'invalid-member');
      refuses(profiledBy({ work: bad }), 'invalid-member');
    }
  });

  it('wants exactly the members of a profile, the time a canonical u128', () => {
    for (const time of ['0', U128]) {
      expect(rootOf(profiledBy({ time_coarse: `"${time}"` }))).toMatchObject({
        profile: { timeCoarse: time },
      });
    }
    const over = '340282366920938463463374607431768211456';
    for (const bad of [`"${over}"`, '"+1"', '"01"', '""', '"1.0"', '5']) {
      refuses(profiledBy({ time_coarse: bad }), 'invalid-member');
    }
    for (const name of ['rows', 'work', 'time_coarse']) {
      refuses(profiledBy({ [name]: undefined }), 'missing-member');
    }
    refuses(profiledBy({ extra: '1' }), 'unknown-member');
  });

  it('wants every node profiled, or none, over all segments', () => {
    const full = node({ profile: profile() });
    const all = node({ profile: profile(), children: `[${full}]` });
    expect(() => decodeResponse(planned(`[${all},${full}]`))).not.toThrow();
    for (const segments of [
      `[${full},${node()}]`,
      `[${node()},${full}]`,
      `[${node({ children: `[${full}]` })}]`,
      `[${node({ profile: profile(), children: `[${full},${node()}]` })}]`,
    ]) {
      refuses(planned(segments), 'mixed-profile');
    }
  });

  it('takes a child at depth 64 and refuses one at 65 before visiting it', () => {
    expect(() => decodeResponse(chain(64))).not.toThrow();
    refuses(chain(65), 'nesting-too-deep');
    refuses(chain(10_000), 'nesting-too-deep');
    // What is at depth 65 is not looked at.
    refuses(chain(64).replace('"children":[]', '"children":[7]'), 'nesting-too-deep');
  });
});
