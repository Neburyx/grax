import { describe, expect, it } from 'vitest';
import { decodeCell, WireError, type WireErrorKind } from '../src/index.ts';

const DB = '0123456789abcdef'.repeat(2);
const MAX_ID = '18446744073709551615';
const PARTS = {
  node: { db: DB, id: '1', labels: [], props: {} },
  edge: { db: DB, id: '2', type: 'T', src: '3', dst: '4', props: {} },
  path: { db: DB, nodes: ['1'], edges: [] },
};
type Tag = keyof typeof PARTS;

/** The wire text of an entity; a member changed to `undefined` is left out. */
const wire = (tag: Tag, change: Record<string, unknown> = {}) =>
  JSON.stringify({ $grax: tag, v: { ...PARTS[tag], ...change } });
const inLists = (levels: number, inner: string) =>
  `${'['.repeat(levels)}${inner}${']'.repeat(levels)}`;
const refuses = (text: string, kind: WireErrorKind) =>
  expect(() => decodeCell(text)).toThrow(new WireError(kind));

const tags: Tag[] = ['node', 'edge', 'path'];
const idPlaces: [Tag, (id: unknown) => Record<string, unknown>][] = [
  ['node', (id) => ({ id })],
  ['edge', (id) => ({ id })],
  ['edge', (src) => ({ src })],
  ['edge', (dst) => ({ dst })],
  ['path', (id) => ({ nodes: [id] })],
  ['path', (id) => ({ nodes: ['1', '2'], edges: [id] })],
];

describe('entity payload', () => {
  it.each(tags)('takes the members of %s in any order', (tag) => {
    const reversed = Object.fromEntries(Object.entries(PARTS[tag]).reverse());
    expect(decodeCell(JSON.stringify({ v: reversed, $grax: tag }))).toEqual(decodeCell(wire(tag)));
  });

  it.each(tags)('wants an object with exactly the members of %s', (tag) => {
    for (const payload of ['null', '[]', '"x"', '1']) {
      refuses(`{"$grax":"${tag}","v":${payload}}`, 'invalid-envelope');
    }
    for (const name of Object.keys(PARTS[tag])) {
      refuses(wire(tag, { [name]: undefined }), 'invalid-entity');
      // The right number of members, one of them under another name.
      refuses(wire(tag, { [name]: undefined, extra: 1 }), 'invalid-entity');
    }
    refuses(wire(tag, { extra: 1 }), 'invalid-entity');
    refuses(wire(tag).replace('"db":', `"db":"${DB}","db":`), 'duplicate-key');
  });

  it.each(tags)('wants 32 lowercase hex digits for the database of %s', (tag) => {
    for (const db of ['0'.repeat(32), 'f'.repeat(32)]) {
      expect(decodeCell(wire(tag, { db }))).toMatchObject({ db });
    }
    const dashed = `${DB.slice(0, 8)}-${DB.slice(9)}`;
    for (const db of [DB.slice(1), `${DB}0`, DB.toUpperCase(), dashed, 'g'.repeat(32), 1]) {
      refuses(wire(tag, { db }), 'invalid-entity');
    }
  });

  it.each(idPlaces)('holds every id of %s to a canonical u64 string (%#)', (tag, place) => {
    for (const id of ['0', MAX_ID]) {
      const decoded = decodeCell(wire(tag, place(id)));
      expect(decoded).toMatchObject(place(id));
    }
    for (const id of ['18446744073709551616', '+1', '-0', '-1', '01', '', ' 1', '1.0', 1, null]) {
      refuses(wire(tag, place(id)), 'invalid-entity');
    }
  });

  it('takes any strings as labels and types, and nothing else', () => {
    const labels = ['b', 'a', 'a', '', '$grax'];
    expect(decodeCell(wire('node', { labels }))).toMatchObject({ labels });
    expect(decodeCell(wire('edge', { type: '' }))).toMatchObject({ relationshipType: '' });
    for (const bad of [[1], [null], 'a', {}]) {
      refuses(wire('node', { labels: bad }), 'invalid-entity');
    }
    refuses(wire('edge', { type: 1 }), 'invalid-entity');
    refuses(wire('path', { nodes: '1' }), 'invalid-entity');
    refuses(wire('path', { edges: {} }), 'invalid-entity');
  });

  it.each<Tag>(['node', 'edge'])('reads the property names of %s literally', (tag) => {
    const props = '{"$grax":1,"$grax-x":{"$grax":"f64","v":"nan"},"__proto__":[]}';
    expect(decodeCell(wire(tag).replace('"props":{}', `"props":${props}`))).toMatchObject({
      props: new Map<string, unknown>([
        ['$grax', { type: 'int', value: 1 }],
        ['$grax-x', { type: 'float', text: 'nan' }],
        ['__proto__', []],
      ]),
    });
    for (const bad of [null, [], 'x']) refuses(wire(tag, { props: bad }), 'invalid-entity');
    refuses(wire(tag).replace('"props":{}', '"props":{"a":1,"\\u0061":2}'), 'duplicate-key');
  });

  it.each(tags)('counts %s as one level, and each property one deeper', (tag) => {
    expect(() => decodeCell(inLists(64, wire(tag)))).not.toThrow();
    refuses(inLists(65, wire(tag)), 'nesting-too-deep');
    if (tag === 'path') return;
    const holding = wire(tag, { props: { a: 1 } });
    expect(() => decodeCell(inLists(63, holding))).not.toThrow();
    refuses(inLists(64, holding), 'nesting-too-deep');
  });

  it('wants one node more than there are edges', () => {
    expect(decodeCell(wire('path', { nodes: ['1', '2'], edges: ['3'] }))).toMatchObject({
      nodes: ['1', '2'],
      edges: ['3'],
    });
    for (const [nodes, edges] of [
      [1, 1],
      [2, 0],
      [3, 1],
      [0, 0],
      [0, 1],
    ]) {
      const ids = (count = 0) => Array<string>(count).fill('1');
      refuses(wire('path', { nodes: ids(nodes), edges: ids(edges) }), 'invalid-entity');
    }
  });

  it('counts the whole envelope against the size limit', () => {
    const sized = (bytes: number) =>
      wire('edge', { type: 'T'.repeat(bytes - wire('edge').length + 1) });
    expect(() => decodeCell(sized(1_048_576))).not.toThrow();
    refuses(sized(1_048_577), 'too-large');
  });
});
