import { randomUUID } from 'node:crypto';
import { existsSync, lstatSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, relative } from 'node:path';
import { buildServer, firstStart, SERVER_COPY, withCopy } from '../e2e/server.ts';
import { filesUnder, staticServer } from '../e2e/static-server.ts';
import { boundaryBreaches } from './boundaries.ts';
import { pageLoad } from './browser.ts';
import {
  type BrowserSuite,
  browserResults,
  caseProblems,
  corpusProblems,
  entryScript,
  FULL_SIZE,
  fullRecordProblems,
  isCode,
  isSource,
  isTypeSource,
  needsProject,
  scannedTestSources,
  specProblems,
  streamProblems,
  type TestResult,
  testDisablers,
  testFileProblems,
  testReportProblems,
  uncommittedServer,
  unlistedTestFiles,
  unsupportedSources,
} from './checks.ts';
import { contentProblems } from './content.ts';
import { loadedSize, loadProblems, sizeProblems } from './load.ts';
import { APP, beside, buildProblems, HARNESS, OUTPUT } from './outputs.ts';
import { installedPackages, installProblems, lockEntries, registryPackages } from './packages.ts';
import {
  licenceProblems,
  managerProblems,
  manifestProblems,
  scriptProblems,
  settingsProblems,
} from './policy.ts';
import {
  BUILD_ID,
  type BuildRecord,
  NOTICES,
  noticeProblems,
  RECORD,
  recordProblems,
  shippedPackages,
} from './provenance.ts';
import {
  REPOSITORY,
  run,
  tool,
  trackedFiles,
  uncommittedServerFiles,
  WORKSPACE,
  workspaceFiles,
} from './repository.ts';

const read = (path: string) => readFileSync(join(WORKSPACE, path), 'utf8');

function refuse(problems: string[]): void {
  if (problems.length > 0) throw new Error(problems.join('\n'));
}

// One answer per run serves both stages that need it.
let registry: ReturnType<typeof registryPackages> | undefined;
const lockedPackages = () => {
  registry ??= registryPackages(lockEntries(read('pnpm-lock.yaml')));
  return registry;
};

/** Installs from the lock alone; the count is of packages on disk, checked against the lock. */
async function install(): Promise<number> {
  const files = workspaceFiles();
  const manifests = files
    .filter((path) => /(^|\/)package\.json$/.test(path))
    .map((path) => ({ path, json: JSON.parse(read(path)) as Record<string, unknown> }));
  const lock = read('pnpm-lock.yaml');
  const manager = manifests.find(({ path }) => path === 'package.json')?.json.packageManager;
  const tracked = trackedFiles().includes('frontend/pnpm-lock.yaml');
  refuse([
    ...manifestProblems(manifests),
    ...settingsProblems(files, read('pnpm-workspace.yaml'), tracked),
    ...managerProblems(lock, manager),
  ]);

  run('pnpm', ['install', '--frozen-lockfile', '--ignore-scripts']);
  refuse(
    scriptProblems([
      ...manifests.map(({ path, json }) => ({ ...json, name: path, version: 'workspace' })),
      ...installedPackages(WORKSPACE),
      ...(await lockedPackages()),
    ]),
  );
  const { skipped, virtualStoreDirMaxLength: longest } = JSON.parse(
    read('node_modules/.modules.yaml'),
  ) as { skipped: string[]; virtualStoreDirMaxLength: number };
  const installed = installedPackages(WORKSPACE);
  refuse(installProblems(read('pnpm-lock.yaml'), installed, skipped, process, longest));
  return installed.length;
}

function sourceFiles(): string[] {
  const files = workspaceFiles();
  refuse(unsupportedSources(files).map((path) => `unsupported source format: ${path}`));
  return files.filter(isSource);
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
  const code = files.filter(isCode);
  refuse((await Promise.all(code.map((path) => boundaryBreaches(path, read(path))))).flat());
  return count;
}

function types(): number {
  const files = workspaceFiles();
  const projects = files.filter((path) => /(^|\/)tsconfig\.json$/.test(path)).map(dirname);
  refuse(
    files
      .filter(needsProject)
      .filter((path) => !projects.includes(dirname(path)))
      .map((path) => `no TypeScript project for ${dirname(path)}`),
  );
  const listed = new Set<string>();
  for (const project of projects) {
    tool('tsc', ['--noEmit', '-p', project]);
    const output = tool('tsc', ['--listFilesOnly', '-p', project]);
    for (const line of output.split('\n')) listed.add(relative(WORKSPACE, line));
  }
  const sources = files.filter(isTypeSource);
  refuse(sources.filter((path) => !listed.has(path)).map((path) => `in no project: ${path}`));
  return sources.length;
}

/** The test projects the gate runs, each as a stage of its own. */
const TEST_PROJECTS = ['unit', 'fixtures'] as const;

/** Runs one test project; every test it lists must run and pass. */
async function testProject(project: (typeof TEST_PROJECTS)[number]): Promise<number> {
  const tests = scannedTestSources(workspaceFiles());
  refuse((await Promise.all(tests.map((path) => testDisablers(path, read(path))))).flat());

  const report = join(REPOSITORY, `target/frontend/test-results/${project}.json`);
  rmSync(report, { force: true });
  const listed = JSON.parse(
    tool('vitest', ['list', '--project', project, '--json', '--no-static-parse']),
  ) as {
    name: string;
    file: string;
  }[];
  // A test file that no project includes would otherwise be left out without a word.
  const taken = (name: string) => {
    const args = ['list', '--filesOnly', '--json', '--project', name];
    const files = JSON.parse(tool('vitest', args)) as { file: string }[];
    return files.map(({ file }) => relative(WORKSPACE, file));
  };
  refuse(unlistedTestFiles(workspaceFiles()));
  refuse(testFileProblems(workspaceFiles(), { unit: taken('unit'), fixtures: taken('fixtures') }));
  const reporters = ['--reporter=default', '--reporter=json', `--outputFile.json=${report}`];
  tool('vitest', ['run', '--project', project, ...reporters]);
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
  const passed = testResults.flatMap((file) =>
    file.assertionResults
      .filter(({ status }) => status === 'passed')
      .map(() => relative(WORKSPACE, file.name)),
  );
  const files = listed.map(({ file }) => relative(WORKSPACE, file));
  refuse(caseProblems(project, files, passed));
  if (project === 'fixtures') {
    const manifest = join(REPOSITORY, 'crates/grax-wire/fixtures/v3/manifest.json');
    const entries = JSON.parse(readFileSync(manifest, 'utf8')) as {
      id: string;
      encoding: string;
    }[];
    const cases = entries.filter(({ encoding }) => encoding !== 'protobuf').map(({ id }) => id);
    refuse(corpusProblems(cases, results));
  }
  return results.length;
}

/** The builds, each by its configuration: what is shipped, and the test page. */
const SHIPPED = 'apps/browser';
const BUILDS = [
  [APP, 'vite.config.ts', SHIPPED],
  [HARNESS, 'vite.harness.config.ts', undefined],
] as const;

/** Both builds, checked alike; the count is of the files of both. */
async function build(): Promise<number> {
  // `target` is a link to the build folder; nothing below it may redirect a delete.
  for (const path of [OUTPUT, APP, dirname(HARNESS), HARNESS]) {
    if (existsSync(path) && !lstatSync(path).isDirectory()) refuse([`not a folder: ${path}`]);
  }
  for (const [dist] of BUILDS) {
    for (const path of [dist, beside(dist, RECORD), beside(dist, BUILD_ID)]) {
      rmSync(path, { recursive: true, force: true });
    }
  }
  let count = 0;
  for (const [dist, config, app] of BUILDS) {
    tool('vite', ['build', '--config', config]);
    const entry = entryScript(readFileSync(join(dist, 'index.html'), 'utf8'));
    if (!entry || !existsSync(join(dist, entry)))
      refuse(['index.html names no emitted entry script']);
    const emitted = filesUnder(dist);
    refuse(recordProblems(WORKSPACE, buildRecord(dist), emitted, app));
    const content = emitted.map((path) => contentProblems(path, readFileSync(join(dist, path))));
    refuse((await Promise.all(content)).flat());
    count += emitted.length;
  }
  const id = randomUUID();
  for (const [dist] of BUILDS) writeFileSync(beside(dist, BUILD_ID), id);
  return count;
}

const buildRecord = (dist: string) =>
  JSON.parse(readFileSync(beside(dist, RECORD), 'utf8')) as BuildRecord;

/** Installed tools, every locked package and every shipped one; the count is of locked packages. */
async function licences(): Promise<number> {
  refuse(buildProblems());
  const listed = Object.values(
    JSON.parse(run('pnpm', ['licenses', 'list', '--recursive', '--json'])) as Record<
      string,
      { name: string; versions: string[]; license: string }[]
    >,
  )
    .flat()
    .flatMap(({ name, versions, license }) =>
      versions.map((version) => ({ name, version, license })),
    );
  const id = ({ name, version }: { name: string; version: string }) => `${name}@${version}`;
  const installed = installedPackages(WORKSPACE).map(id);
  const named = listed.map(id);
  refuse([
    ...installed.filter((one) => !named.includes(one)).map((one) => `no licence listed: ${one}`),
    ...named
      .filter((one) => !installed.includes(one))
      .map((one) => `listed, not installed: ${one}`),
    ...licenceProblems(listed, true),
  ]);
  const locked = await lockedPackages();
  refuse(licenceProblems(locked, true));

  const { packages, refused } = shippedPackages(WORKSPACE, buildRecord(APP).modules, SHIPPED);
  const text = readFileSync(join(APP, NOTICES), 'utf8');
  refuse([...refused, ...licenceProblems(packages, false), ...noticeProblems(text, packages)]);
  return locked.length;
}

/** The first load of the built page; the count is of the files measured. */
async function size(): Promise<number> {
  refuse(buildProblems());
  const server = await staticServer(APP);
  try {
    const load = await pageLoad(server.origin);
    refuse(loadProblems(server, load));
    const measured = loadedSize(
      server.files,
      server.log.map(({ path }) => path),
    );
    console.log(`first load: ${measured.bytes} bytes gzipped`);
    refuse(sizeProblems(measured.bytes));
    return measured.files;
  } finally {
    await server.close();
  }
}

/** The browser tests, on the built page and a server built from this checkout. */
async function browser(fullSize = false): Promise<number> {
  refuse(buildProblems());
  refuse(uncommittedServer(uncommittedServerFiles()));
  const specs = workspaceFiles().filter((path) => path.startsWith('e2e/'));
  refuse((await Promise.all(specs.map((path) => testDisablers(path, read(path))))).flat());
  const report = join(OUTPUT, 'test-results/browser.json');
  const playwright = (args: string[]) => {
    rmSync(report, { force: true });
    process.env.PLAYWRIGHT_JSON_OUTPUT_NAME = report;
    // The first build of the server takes minutes.
    run(join(WORKSPACE, 'node_modules/.bin/playwright'), args, 1_800_000);
    return JSON.parse(readFileSync(report, 'utf8')) as { suites: BrowserSuite[] };
  };
  const list = ['test', '--list', '--reporter=list,json'];
  const leftOut = fullSize ? [] : ['--grep-invert', FULL_SIZE];
  const all = browserResults(playwright(list).suites);
  const files = playwright([...list, ...leftOut]).suites;
  const listed = browserResults(files);
  const names = (tests: TestResult[]) => tests.map(({ name }) => name);
  // Before anything is run.
  refuse(streamProblems(names(all), names(listed), fullSize));
  if (!fullSize) console.log(`left out: ${all.length - listed.length} tagged ${FULL_SIZE}`);
  // As the tests build it. They start a copy of it, and it is started once before any of them.
  const built = buildServer(REPOSITORY, join(OUTPUT, 'cargo'));
  let started = 0;
  const results = await withCopy(built, tmpdir(), async (program) => {
    process.env[SERVER_COPY] = program;
    try {
      await firstStart({ command: [program], parent: tmpdir() }, console.log);
      started = Date.now();
      return browserResults(playwright(['test', '--reporter=list,json', ...leftOut]).suites);
    } finally {
      delete process.env[SERVER_COPY];
    }
  });
  const present = specs.filter((path) => path.endsWith('.spec.ts')).map((path) => path.slice(4));
  const titles = files.map(({ title }) => title);
  refuse(specProblems(present, titles));
  refuse(
    testReportProblems(
      listed.map(({ name }) => name),
      results,
    ),
  );
  // A report names each case by its spec first.
  const fileOf = ({ name }: TestResult) => `e2e/${name.split(' > ')[0]}`;
  const passed = results.filter(({ status }) => status === 'passed');
  refuse(caseProblems('browser', listed.map(fileOf), passed.map(fileOf), fullSize));
  if (fullSize) {
    const record = join(OUTPUT, 'test-results/stream-full.json');
    refuse(
      fullRecordProblems(
        existsSync(record) ? JSON.parse(readFileSync(record, 'utf8')) : undefined,
        started,
      ),
    );
  }
  return results.length;
}

/** In gate order. Each returns how much it checked. */
export const STAGES: [string, (fullSize?: boolean) => number | Promise<number>][] = [
  ['install', install],
  ['format', format],
  ['lint', lint],
  ['types', types],
  ...TEST_PROJECTS.map((name): [string, () => Promise<number>] => [name, () => testProject(name)]),
  ['build', build],
  ['size', size],
  ['licences', licences],
  ['browser', browser],
];
