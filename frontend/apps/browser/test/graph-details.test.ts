/** The panel beside a drawing, as it is first drawn. */
import type { Cell } from '@grax/wire';
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import '../src/format/text.ts';
import { type Chosen, GraphDetails, type Tally } from '../src/views/graph-details.tsx';

const tally = (drawn: number, all = drawn): Tally => ({ drawn, all });
const panel = (chosen?: Chosen, labels = new Map<string | undefined, Tally>()) =>
  renderToStaticMarkup(
    createElement(GraphDetails, {
      id: 1,
      chosen,
      labels,
      types: new Map<string, Tally>(),
      idOnly: { nodes: 0, edges: 0 },
      total: { nodes: tally(2, 1_500), edges: tally(0) },
      onClose: () => {},
      onStyle: () => {},
      onMore: () => {},
    }),
  );
const node = (props: [string, Cell][], labels: string[] = []): Chosen => ({
  node: { id: '7', entity: { labels, props: new Map(props) } },
});

describe('the overview', () => {
  it('counts what is shown against all, by label', () => {
    const html = panel(
      undefined,
      new Map<string | undefined, Tally>([
        ['Person', tally(1, 3)],
        [undefined, tally(2)],
      ]),
    );
    expect(html).toContain('2 of 1,500');
    expect(html).toContain('aria-label="Style Person (1 of 3)"');
    // No label, no style to be chosen.
    expect(html).not.toContain('Style No label');
  });

  it('lists no more than 100 labels', () => {
    const many = new Map(Array.from({ length: 101 }, (_, at) => [`L${at}`, tally(1)]));
    expect(panel(undefined, many).match(/aria-label="Style L/g)).toHaveLength(100);
  });
});

describe('the chosen one', () => {
  it('shows names, labels, keys and values as text, controls as their escapes', () => {
    const mark = '<img src=x>\u202e';
    const html = panel(
      node(
        [
          ['name', mark],
          [`${mark}key`, 'v'],
        ],
        [mark],
      ),
    );
    expect(html).not.toContain('<img');
    expect(html).not.toContain('\u202e');
    expect(html).toContain('&lt;img');
  });

  it('cuts a long value and offers the whole, by a name with no control in it', () => {
    const html = panel(node([['k\u202e', 'x'.repeat(100_000)]]));
    expect(html.length).toBeLessThan(10_000);
    expect(html).toContain('aria-label="Show whole: k\\u202E"');
  });

  it('cuts a long name of a property, and lists no more than 100', () => {
    const props = Array.from({ length: 103 }, (_, at): [string, Cell] => [`k${at}`, 'v']);
    props[0] = ['n'.repeat(100_000), 'v'];
    const html = panel(node(props));
    expect(html.length).toBeLessThan(30_000);
    expect(html.match(/<dt>/g)).toHaveLength(101);
    expect(html).toContain('and 3 more');
  });

  it('says of one known by its id alone that it was not returned', () => {
    const html = panel({ node: { id: '7', entity: null } });
    expect(html).toContain('did not return this node');
    expect(html).not.toContain('Properties');
  });
});
