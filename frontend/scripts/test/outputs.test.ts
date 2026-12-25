import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it, onTestFinished } from 'vitest';
import { buildProblems } from '../outputs.ts';

/** Two builds as the build stage leaves them. */
function pair() {
  const folder = mkdtempSync(join(tmpdir(), 'builds-'));
  onTestFinished(() => rmSync(folder, { recursive: true, force: true }));
  const emitted = ['THIRD-PARTY-NOTICES.txt', 'assets/a.js', 'index.html'];
  const builds: [string, string[]][] = ['dist', 'harness/dist'].map((name) => {
    const dist = join(folder, name);
    mkdirSync(join(dist, 'assets'), { recursive: true });
    for (const file of emitted) writeFileSync(join(dist, file), 'x');
    writeFileSync(join(dist, '../provenance.json'), JSON.stringify({ emitted }));
    writeFileSync(join(dist, '../build-id'), 'a');
    return [dist, ['index.html']];
  });
  return { folder, builds };
}

const NONE = [expect.stringContaining('no build to test')];

it('takes two whole builds of one run', () => {
  expect(buildProblems(pair().builds)).toEqual([]);
});

it.each([
  ['a missing page', 'dist/index.html'],
  ['missing notices', 'dist/THIRD-PARTY-NOTICES.txt'],
  ['a missing asset', 'harness/dist/assets/a.js'],
  ['a missing record', 'provenance.json'],
  ['no id, as a failed or a later build leaves it', 'build-id'],
  ['no second build', 'harness'],
])('refuses %s', (_, gone) => {
  const { folder, builds } = pair();
  rmSync(join(folder, gone), { recursive: true });
  expect(buildProblems(builds)).toEqual(NONE);
});

it.each([
  ['a file the build did not emit', 'dist/more.js', 'x'],
  ['a record that cannot be read', 'provenance.json', '{'],
  ['a record that lists nothing', 'provenance.json', '{}'],
])('refuses %s', (_, path, text) => {
  const { folder, builds } = pair();
  writeFileSync(join(folder, path), text);
  expect(buildProblems(builds)).toEqual(NONE);
});

it('refuses a page that the build needs and never emitted', () => {
  const { builds } = pair();
  const needing = builds.map(([dist]): [string, string[]] => [dist, ['plain.html']]);
  expect(buildProblems(needing)).toEqual(NONE);
});

it('refuses ids of two runs', () => {
  const { folder, builds } = pair();
  writeFileSync(join(folder, 'harness/build-id'), 'b');
  expect(buildProblems(builds)).toEqual([expect.stringContaining('not of one run')]);
});
