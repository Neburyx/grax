/** Where the two builds go: the application, which is shipped, and the test page, which is not. */
import { existsSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { filesUnder } from '../e2e/static-server.ts';
import { BUILD_ID, type BuildRecord, NOTICES, RECORD } from './provenance.ts';
import { REPOSITORY } from './repository.ts';

export const OUTPUT = join(REPOSITORY, 'target/frontend');
export const APP = join(OUTPUT, 'dist');
export const HARNESS = join(OUTPUT, 'harness/dist');

/** What is kept of a build stands beside its folder. */
export const beside = (dist: string, name: string) => join(dirname(dist), name);

/** The two builds with the pages each must have. */
const BUILDS: [string, string[]][] = [
  [APP, ['index.html']],
  [HARNESS, ['index.html', 'plain.html']],
];

/** The folder holds what its record says the build emitted, no less and no more. */
function whole(dist: string, pages: string[]): boolean {
  try {
    const { emitted } = JSON.parse(readFileSync(beside(dist, RECORD), 'utf8')) as BuildRecord;
    const needed = [...pages, NOTICES].every((path) => emitted.includes(path));
    return needed && filesUnder(dist).sort().join('\n') === [...emitted].sort().join('\n');
  } catch {
    // No folder, no record, or a record that cannot be read.
    return false;
  }
}

/** What every reader of a build asks first: both are whole, and of one run of the build stage. */
export function buildProblems(builds = BUILDS): string[] {
  const ids = builds.map(([dist]) => {
    const id = beside(dist, BUILD_ID);
    return existsSync(id) ? readFileSync(id, 'utf8') : '';
  });
  if (builds.some(([dist, pages], at) => !ids[at] || !whole(dist, pages))) {
    return ['there is no build to test: run `pnpm gate --only build` first'];
  }
  return new Set(ids).size === 1 ? [] : ['the builds are not of one run of the build stage'];
}
