import type { Marked } from '@grax/graph-view';
import { describe, expect, it } from 'vitest';
import {
  goneOf,
  hanging,
  hiddenCount,
  hide,
  NOTHING,
  neighbours,
  only,
} from '../src/views/graph-hide.ts';

/** A node for each letter, and a line for each pair, named by its ends. */
const drawn = (nodes: string, ...lines: string[]) =>
  ({
    nodes: [...nodes].map((id) => ({ id })),
    edges: lines.map((id) => ({ id, source: id[0], target: id[1] })),
  }) as unknown as Marked;

/** `a` has a loop, a leaf `l` and two neighbours joined to each other; `z` stands alone. */
const graph = drawn('ablcz', 'ab', 'al', 'ac', 'bc', 'aa');

describe('what is hidden', () => {
  it('takes the lines of a hidden node with it, and counts them as part of it', () => {
    const hidden = hide(NOTHING, ['a']);
    expect([...goneOf(graph, hidden).edges]).toEqual(['ab', 'al', 'ac', 'aa']);
    expect(hiddenCount(graph, hidden)).toBe(1);
  });

  it('counts a line hidden between nodes that are shown, until one of them is hidden too', () => {
    const line = hide(NOTHING, [], ['bc']);
    expect(hiddenCount(graph, line)).toBe(1);
    expect(hiddenCount(graph, hide(line, ['b']))).toBe(1);
  });

  it('adds to what was hidden and leaves that as it was', () => {
    const one = hide(NOTHING, ['z']);
    const two = hide(one, ['l'], ['bc']);
    expect([[...two.nodes], [...two.lines]]).toEqual([['z', 'l'], ['bc']]);
    expect([...one.nodes, ...NOTHING.nodes, ...NOTHING.lines]).toEqual(['z']);
  });
});

describe('contracting', () => {
  it('takes the neighbours that hang on the node alone, its loop aside', () => {
    expect([...neighbours(graph, NOTHING, 'a')]).toEqual(['b', 'l', 'c']);
    expect(hanging(graph, NOTHING, 'a')).toEqual(['l']);
    expect(hanging(graph, NOTHING, 'z')).toEqual([]);
  });

  it('judges by the lines that are shown', () => {
    // With the line between them hidden, `b` and `c` hang on `a` as well.
    expect(hanging(graph, hide(NOTHING, [], ['bc']), 'a')).toEqual(['b', 'l', 'c']);
    // A hidden leaf is not taken again.
    expect(hanging(graph, hide(NOTHING, ['l']), 'a')).toEqual([]);
  });
});

describe('showing one node and its neighbours', () => {
  it('hides every other node', () => {
    expect([...only(graph, NOTHING, 'l').nodes]).toEqual(['b', 'c', 'z']);
  });

  it('brings nothing back that was hidden', () => {
    const before = hide(NOTHING, ['b'], ['al']);
    const after = only(graph, before, 'a');
    // With its line hidden, `l` is no neighbour any more.
    expect([...after.nodes].sort()).toEqual(['b', 'l', 'z']);
    expect([...after.lines]).toEqual(['al']);
  });
});
