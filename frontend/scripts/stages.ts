import { existsSync, lstatSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import { boundaryBreaches } from './boundaries.ts';
import {
  entryScript,
  type TestResult,
  testDisablers,
  testReportProblems,
  unsupportedSources,
} from './checks.ts';
import { REPOSITORY, run, tool, WORKSPACE, workspaceFiles } from './repository.ts';

const read = (path: string) => readFileSync(join(WORKSPACE, path), 'utf8');

function refuse(problems: string[]): void {
  if (problems.length > 0) throw new Error(problems.join('\n'));
}

/** Installs from the lock alone; the count is of packages on disk, checked against the lock. */
function install(): number {
  run('pnpm', ['install', '--frozen-lockfile', '--ignore-scripts']);
  // The first document of the lock file is pnpm's own; the project's is the last.
  const project = read('pnpm-lock.yaml').split('\n---\n').at(-1) ?? '';
  const snapshots = project.split('\nsnapshots:\n')[1] ?? '';
  const locked = [...snapshots.matchAll(/^ {2}\S.*:( \{\})?$/gm)].length;
  const { skipped } = JSON.parse(read('node_modules/.modules.yaml')) as { skipped: string[] };
  const installed = readdirSync(join(WORKSPACE, 'node_modules/.pnpm'), {
    withFileTypes: true,
  }).filter((entry) => entry.isDirectory() && entry.name !== 'node_modules').length;
  if (installed !== locked - skipped.length) {
    refuse([`${installed} packages installed, the lock asks for ${locked - skipped.length}`]);
  }
  return installed;
}

function sourceFiles(): string[] {
  const files = workspaceFiles();
  refuse(unsupportedSources(files).map((path) => `unsupported source format: ${path}`));
  return files.filter((path) => /\.([cm]?[jt]s|json|css|html)$/.test(path));
}

/** Runs Biome on exactly these files and fails if it passed over any of them. */
function biome(args: string[], files: string[]): number {
  const output = tool('biome', [...args, ...files]);
  const processed = Number(/Checked (\d+) files?/.exec(output)?.[1] ?? 0);
  if (processed !== files.length) {
    refuse([`Biome processed ${processed} of ${files.length} source files`]);
  }
  return processed;
}

function format(): number {
  return biome(['format'], sourceFiles());
}

async function lint(): Promise<number> {
  const files = sourceFiles();
  const count = biome(['lint', '--error-on-warnings'], files);
  const code = files.filter((path) => /\.([cm]?[jt]s|html)$/.test(path));
  refuse((await Promise.all(code.map((path) => boundaryBreaches(path, read(path))))).flat());
  return count;
}

function types(): number {
  const files = workspaceFiles();
  const projects = files.filter((path) => /(^|\/)tsconfig\.json$/.test(path)).map(dirname);
  refuse(
    files
      .filter((path) => /^packages\/[^/]+\/package\.json$/.test(path))
      .filter((path) => !projects.includes(dirname(path)))
      .map((path) => `no TypeScript project for ${dirname(path)}`),
  );
  const listed = new Set<string>();
  for (const project of projects) {
    tool('tsc', ['--noEmit', '-p', project]);
    const output = tool('tsc', ['--listFilesOnly', '-p', project]);
    for (const line of output.split('\n')) listed.add(relative(WORKSPACE, line));
  }
  const sources = files.filter((path) => /\.[cm]?ts$/.test(path));
  refuse(sources.filter((path) => !listed.has(path)).map((path) => `in no project: ${path}`));
  return sources.length;
}

async function unit(): Promise<number> {
  const tests = workspaceFiles().filter((path) => /(^|\/)test\/.*\.ts$|\.test\.ts$/.test(path));
  refuse((await Promise.all(tests.map((path) => testDisablers(path, read(path))))).flat());

  const report = join(REPOSITORY, 'target/frontend/test-results/unit.json');
  rmSync(report, { force: true });
  const listed = JSON.parse(
    tool('vitest', ['list', '--project', 'unit', '--json', '--no-static-parse']),
  ) as {
    name: string;
    file: string;
  }[];
  const reporters = ['--reporter=default', '--reporter=json', `--outputFile.json=${report}`];
  tool('vitest', ['run', '--project', 'unit', ...reporters]);
  const { testResults } = JSON.parse(readFileSync(report, 'utf8')) as {
    testResults: {
      name: string;
      assertionResults: { ancestorTitles: string[]; title: string; status: string }[];
    }[];
  };
  const results: TestResult[] = testResults.flatMap((file) =>
    file.assertionResults.map((test) => ({
      name: `${file.name}: ${[...test.ancestorTitles, test.title].join(' > ')}`,
      status: test.status,
    })),
  );
  const names = listed.map((test) => `${test.file}: ${test.name}`);
  refuse(testReportProblems(names, results));
  return results.length;
}

function build(): number {
  // `target` is a link to the build folder; nothing below it may redirect the delete.
  const dist = join(REPOSITORY, 'target/frontend/dist');
  for (const path of [dirname(dist), dist]) {
    if (existsSync(path) && !lstatSync(path).isDirectory()) refuse([`not a folder: ${path}`]);
  }
  rmSync(dist, { recursive: true, force: true });
  tool('vite', ['build']);
  const entry = entryScript(readFileSync(join(dist, 'index.html'), 'utf8'));
  if (!entry || !existsSync(join(dist, entry)))
    refuse(['index.html names no emitted entry script']);
  return readdirSync(dist, { recursive: true, withFileTypes: true }).filter((e) => e.isFile())
    .length;
}

/** In gate order. Each returns how much it checked. */
export const STAGES: [string, () => number | Promise<number>][] = [
  ['install', install],
  ['format', format],
  ['lint', lint],
  ['types', types],
  ['unit', unit],
  ['build', build],
];
