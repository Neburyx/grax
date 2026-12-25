/** What the editor's colours must hold, from the files that state them and the server's words. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { KEYWORDS } from '../../packages/language/src/tokens.ts';
import { REPOSITORY, WORKSPACE } from '../repository.ts';

const read = (path: string) => readFileSync(join(WORKSPACE, path), 'utf8');

it('colours the words the server reserves, no more and no less', () => {
  const lexer = readFileSync(join(REPOSITORY, 'crates/grax-query/src/lexer.rs'), 'utf8');
  const table = /fn reserved_token[\s\S]*?_ => return None/.exec(lexer)?.[0] ?? '';
  const words = [...table.matchAll(/"([A-Z]+)" =>/g)].map(([, word]) => word);
  expect([...KEYWORDS].sort()).toEqual(words.sort());
});

const luminance = ([r = 0, g = 0, b = 0]: number[]) => {
  const [x = 0, y = 0, z = 0] = [r, g, b].map((part) => {
    const value = part / 255;
    return value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * x + 0.7152 * y + 0.0722 * z;
};
const contrast = (one: number[], other: number[]) => {
  const [low = 0, high = 0] = [luminance(one), luminance(other)].sort((a, b) => a - b);
  return (high + 0.05) / (low + 0.05);
};
/** The colours of a theme: the first block of the tokens is light, the second dark. */
function colours(block: number) {
  const css = read('apps/browser/src/styles/tokens.css');
  const body = [...css.matchAll(/:root[^{]*\{([^}]*)\}/g)][block]?.[1] ?? '';
  return (name: string) => {
    const hex = new RegExp(`${name}: #([0-9a-f]{6});`).exec(body)?.[1] ?? '';
    expect(hex, name).not.toBe('');
    return [0, 2, 4].map((at) => Number.parseInt(hex.slice(at, at + 2), 16));
  };
}

it.each([
  ['light', 0],
  ['dark', 1],
])('can be read in the %s theme, on the surface and under the selection', (_, block) => {
  const colour = colours(block);
  const theme = read('packages/language/src/theme.ts');
  const strength = Number(/var\(--accent\) (\d+)%/.exec(theme)?.[1]) / 100;
  const surface = colour('--surface');
  const accent = colour('--accent');
  const selected = surface.map((part, at) => part + ((accent[at] ?? 0) - part) * strength);
  const names = ['--text', '--text-2', '--tok-keyword', '--tok-string', '--tok-number'];
  for (const name of [...names, '--tok-parameter', '--tok-mark']) {
    expect(contrast(colour(name), surface), name).toBeGreaterThanOrEqual(4.5);
    expect(contrast(colour(name), selected), `${name} selected`).toBeGreaterThanOrEqual(4.5);
  }
});

it('holds the two dark blocks equal, each a value for every colour of the light one', () => {
  const css = read('apps/browser/src/styles/tokens.css');
  const [light = [], bySystem = [], byChoice = []] = [
    ...css.matchAll(/:root[^{]*\{([^}]*)\}/g),
  ].map(([, body = '']) => Array.from(body.matchAll(/([\w-]+):\s*([^;]+);/g), (found) => found[0]));
  const declared = (block: string[]) =>
    block.map((line) => line.replace(/\s+/g, ' ')).filter((line) => !/^--(font|mono):/.test(line));
  expect(declared(byChoice)).toEqual(declared(bySystem));
  const names = (block: string[]) => declared(block).map((line) => line.split(':')[0]);
  expect(names(bySystem)).toEqual(names(light));
});

/** Each pair of the design notes that a mark, a box or the line under a table is drawn in. */
const PAIRS: [on: string, behind: string, needs: number][] = [
  ['--accent-text', '--surface', 4.5],
  // The line that says "Read-only", and the outline and knob of the switch that is off.
  ['--accent-text', '--accent-soft', 4.5],
  ['--control', '--surface', 3],
  ...['--ok', '--warn', '--fail', '--unk'].flatMap((tone): [string, string, number][] => [
    [tone, '--surface', 4.5],
    [tone, `${tone}-bg`, 4.5],
    ['--text', `${tone}-bg`, 4.5],
  ]),
  ...['--warn', '--fail', '--unk'].map((tone): [string, string, number] => [
    `${tone}-line`,
    '--surface',
    3,
  ]),
  // The marks of a drawing on its canvas, and the words beside them.
  ...['--graph-edge', ...[0, 1, 2, 3, 4, 5, 6].map((at) => `--graph-n${at}`)].map(
    (mark): [string, string, number] => [mark, '--graph-canvas', 3],
  ),
  // The letters inside a node, on its fill.
  ...[0, 1, 2, 3, 4, 5, 6].map((at): [string, string, number] => [
    `--graph-i${at}`,
    `--graph-n${at}`,
    4.5,
  ]),
  ['--text', '--graph-canvas', 4.5],
  ['--text-2', '--graph-canvas', 4.5],
];

it.each([
  ['light', 0],
  ['dark', 1],
])('can tell how a result ended in the %s theme', (_, block) => {
  const colour = colours(block);
  for (const [on, behind, needs] of PAIRS) {
    expect(contrast(colour(on), colour(behind)), `${on} on ${behind}`).toBeGreaterThanOrEqual(
      needs,
    );
  }
});

/** The pairs of text, buttons and the focus ring, and what each may be drawn on. */
const CONTROLS: typeof PAIRS = [
  ...['--surface', '--ground', '--hover'].flatMap((behind): typeof PAIRS => [
    ['--text', behind, 4.5],
    ['--text-2', behind, 4.5],
  ]),
  ['--on-accent', '--accent', 4.5],
  // A ring is drawn outside its control, over the box that holds it.
  ...['--surface', '--ground', '--accent-soft', '--warn-bg'].map(
    (behind): [string, string, number] => ['--focus', behind, 3],
  ),
];

it.each([
  ['light', 0],
  ['dark', 1],
])('can read each control and see its focus ring in the %s theme', (_, block) => {
  const colour = colours(block);
  for (const [on, behind, needs] of CONTROLS) {
    expect(contrast(colour(on), colour(behind)), `${on} on ${behind}`).toBeGreaterThanOrEqual(
      needs,
    );
  }
});
