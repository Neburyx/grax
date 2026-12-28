import type { Cell } from '@grax/wire';
import { describe, expect, it } from 'vitest';
import type { Table } from '../src/format/json.ts';
import { graphOf, styledBy } from '../src/views/graph-view.tsx';

const node = (name: string): Cell => ({
  type: 'node',
  db: 'd',
  id: '1',
  labels: ['P'],
  props: new Map([['name', name]]),
});
const edge: Cell = {
  type: 'edge',
  id: '9',
  relationshipType: 'KNOWS',
  db: 'd',
  src: '1',
  dst: '1',
  props: new Map([['bel', 'x']]),
};
const drawn = (...cells: Cell[]) =>
  graphOf({ columns: cells.map((_, at) => `c${at}`), rows: [cells] } as Table, 1);

describe('the name shown on hover', () => {
  it('is whole up to a thousand characters', () => {
    const name = `${'a'.repeat(999)}z`;
    expect(drawn(node(name)).nodes[0]?.whole).toBe(name);
  });

  it('keeps its end where it is longer', () => {
    const whole = drawn(node(`A${'a'.repeat(1_500)}Z`)).nodes[0]?.whole ?? '';
    expect([...whole]).toHaveLength(1_000);
    expect(whole.startsWith('Aa') && whole.includes('…') && whole.endsWith('aZ')).toBe(true);
  });
});

describe('the text of a relationship', () => {
  it('is its type where what is stored names no property', () => {
    const styled = styledBy(drawn(node('n'), edge), {
      label: new Map(),
      type: new Map([['KNOWS', { text: 'label' }]]),
    });
    expect(styled.edges.get('9')?.text).toBeUndefined();
  });
});
