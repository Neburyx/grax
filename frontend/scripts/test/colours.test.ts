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

it.each([
  ['light', 0],
  ['dark', 1],
])('can be read in the %s theme, on the surface and under the selection', (_, block) => {
  const css = read('apps/browser/src/styles/tokens.css');
  const body = [...css.matchAll(/:root[^{]*\{([^}]*)\}/g)][block]?.[1] ?? '';
  const colour = (name: string) => {
    const hex = new RegExp(`${name}: #([0-9a-f]{6});`).exec(body)?.[1] ?? '';
    expect(hex, name).not.toBe('');
    return [0, 2, 4].map((at) => Number.parseInt(hex.slice(at, at + 2), 16));
  };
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
