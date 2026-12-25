import { EditorState } from '@codemirror/state';
import { describe, expect, it } from 'vitest';
import { source, written } from '../src/completion.ts';

const NONE = { labels: [], relationshipTypes: [], propertyKeys: [] };

/** What a source gives with the cursor where the text has `|`. */
function ask(from: ReturnType<typeof source>, marked: string) {
  const pos = marked.indexOf('|');
  const state = EditorState.create({ doc: marked.slice(0, pos) + marked.slice(pos + 1) });
  return from({ state, pos });
}

const offered = (marked: string, names: Parameters<typeof source>[0]) => ask(source(names), marked);

describe('the completion source', () => {
  it('gives the word to replace and each name as it is', () => {
    const names = () => ({ ...NONE, labels: ['Person', 'City'] });
    expect(offered('MATCH (n:Pe|rs) RETURN n', names)).toEqual({
      from: 9,
      to: 13,
      options: [{ label: 'Person' }, { label: 'City' }],
      validFor: expect.any(RegExp),
    });
  });

  it('reads the whole text, over its lines', () => {
    const names = () => ({ ...NONE, relationshipTypes: ['KNOWS'] });
    expect(offered('MATCH (a)-\n[r:|', names)?.options).toEqual([{ label: 'KNOWS' }]);
  });

  it('gives nothing where no name belongs', () => {
    expect(offered('RETURN |', () => ({ ...NONE, labels: ['Person'] }))).toBeNull();
    expect(offered('MATCH (n:|', () => NONE)).toBeNull();
  });

  it('keeps its answer only while the word can still be a name', () => {
    const kept = offered('(n:|', () => ({ ...NONE, labels: ['A'] }))?.validFor;
    for (const word of ['', 'a', '_a1']) expect(word).toMatch(kept as RegExp);
    for (const word of ['1', 'a ', 'a.', 'é']) expect(word).not.toMatch(kept as RegExp);
  });

  it('draws a name of more than 200 characters cut, and keeps it whole', () => {
    const [whole, long] = ['a'.repeat(200), 'b'.repeat(201)];
    expect(offered('(n:|', () => ({ ...NONE, labels: [whole, long] }))?.options).toEqual([
      { label: whole },
      { label: long, displayLabel: `${'b'.repeat(200)}…` },
    ]);
  });

  it('asks for the names each time it is asked', () => {
    let labels = ['Old'];
    const one = source(() => ({ ...NONE, labels }));
    expect(ask(one, '(n:|')?.options).toEqual([{ label: 'Old' }]);
    labels = ['New'];
    expect(ask(one, '(n:|')?.options).toEqual([{ label: 'New' }]);
    labels = [];
    expect(ask(one, '(n:|')).toBeNull();
  });
});

describe('a name already written', () => {
  it.each([
    ['n.name|', true],
    ['n.na|me', true],
    ['n.|name', true],
    ['n.nam|', false],
    ['n.xname|', false],
    ['n.|namex', false],
    ['n.name|_full', false],
    ['n.full_|name', false],
    ['name\nn.|', false],
  ])('in %j: %s', (marked, is) => {
    const at = marked.indexOf('|');
    const doc = marked.slice(0, at) + marked.slice(at + 1);
    const state = EditorState.create({ doc, selection: { anchor: at } });
    expect(written(state, 'name')).toBe(is);
  });
});
