import { bare, type Node, propertyName, syntaxNodes } from './source.ts';

const BUILT = /^target\/|(^|\/)node_modules\/|\.tsbuildinfo$/;
const BUILT_FRONTEND = /^frontend\/(.*\/)?(dist|build|coverage|test-results|playwright-report)\//;
const DISABLERS = new Set(['skip', 'skipIf', 'runIf', 'todo', 'only', 'fail', 'fails', 'fixme']);
const TEST_APIS = ['it', 'test', 'describe', 'suite'];
const HOOKS = ['beforeEach', 'afterEach'];
const UNSUPPORTED =
  /\.([cm]?[jt]sx?|vue|svelte|astro|mdx|css|scss|sass|less|styl|stylus|pcss|postcss|sss)$/i;
const SUPPORTED = /\.([cm]?[jt]s|tsx|css)$/;
/** A CSS Module, which imports in forms of its own; other style kinds are refused as they are. */
const MODULE_SHEET = /\.module\.css$/i;

/** Scripts and style sheets that the checks cannot read. */
export function unsupportedSources(paths: string[]): string[] {
  return paths.filter(
    (path) => (UNSUPPORTED.test(path) && !SUPPORTED.test(path)) || MODULE_SHEET.test(path),
  );
}

/** What format and lint read. */
export const isSource = (path: string) => /\.([cm]?[jt]s|tsx|json|css|html)$/.test(path);
/** What lint also holds to the boundaries between folders. */
export const isCode = (path: string) => /\.([cm]?[jt]s|tsx|html|css)$/.test(path);
/** What has to be in a TypeScript project. */
export const isTypeSource = (path: string) => /\.([cm]?ts|tsx)$/.test(path);
/** A manifest whose folder has to have a TypeScript project. */
export const needsProject = (path: string) => /^(packages|apps)\/[^/]+\/package\.json$/.test(path);

/** Tracked paths, relative to the repository root, that are built output. */
export function trackedBuildOutput(paths: string[]): string[] {
  return paths.filter((path) => BUILT.test(path) || BUILT_FRONTEND.test(path));
}

export function inventoryDifference(
  before: Map<string, string>,
  after: Map<string, string>,
): string[] {
  const paths = new Set([...before.keys(), ...after.keys()]);
  return [...paths]
    .filter((path) => before.get(path) !== after.get(path))
    .map((path) => {
      const change = before.has(path) ? (after.has(path) ? 'changed' : 'deleted') : 'new';
      return `${change}: ${path}`;
    });
}

/** The names along `it.each(rows)` or `context.task`, from the root. */
function chain(value: unknown): string[] {
  const node = bare(value);
  if (node?.type === 'Identifier') return [node.name as string];
  if (node?.type === 'CallExpression') return chain(node.callee);
  if (node?.type !== 'MemberExpression') return [];
  return [...chain(node.object), propertyName(node.property, node.computed) ?? ''];
}

/** Test and hook callbacks, each with the parameter that receives its test context. */
function testContexts(nodes: Node[]): (Node & { context?: Node })[] {
  return nodes.flatMap((node) => {
    if (node.type !== 'CallExpression') return [];
    const names = chain(node.callee);
    if (![...TEST_APIS, ...HOOKS].includes(names[0] ?? '') || names.includes('each')) return [];
    return (node.arguments as Node[])
      .filter((argument) => /FunctionExpression$/.test(argument.type))
      .map((node) => ({
        ...node,
        context: (node.params as Node[])[names.includes('for') ? 1 : 0],
      }));
  });
}

/**
 * What can keep a test from running or counting: `it.only`, a destructured `skip`, or a computed
 * member of a test function or context that cannot be read.
 */
export async function testDisablers(path: string, source: string): Promise<string[]> {
  const nodes = await syntaxNodes(path, source);
  const contexts = testContexts(nodes);
  // A test function anywhere, or a context inside the callback that received it.
  const guarded = (object: unknown) => {
    const root = chain(object)[0] ?? '';
    const at = Number((object as Node | undefined)?.start);
    return (
      TEST_APIS.includes(root) ||
      contexts.some((c) => c.context?.name === root && at >= Number(c.start) && at < Number(c.end))
    );
  };
  const found: string[] = [];
  const check = (name: string | undefined, object: unknown) => {
    if (name !== undefined) {
      if (DISABLERS.has(name)) found.push(`${path}: .${name}`);
    } else if (object === true || guarded(object)) {
      found.push(`${path}: computed test member`);
    }
  };
  for (const node of nodes) {
    if (node.type === 'MemberExpression') {
      check(propertyName(node.property, node.computed), node.object);
    } else if (node.type === 'ObjectPattern') {
      const isContext = contexts.some(({ context }) => context === node);
      const declarator = nodes.find((other) => other.id === node);
      for (const entry of node.properties as Node[]) {
        if (entry.type !== 'Property') continue;
        check(propertyName(entry.key, entry.computed), isContext || declarator?.init);
      }
    }
  }
  return found;
}

export interface TestResult {
  name: string;
  status: string;
}

/** A file that calls itself a test, whatever it is written in. */
const TEST_FILE = /\.(test|spec)\.[^/]*$/i;
/** The specs of the browser stage, which itself asks that each of them is listed. */
const BROWSER_SPEC = /^e2e\/[^/]+\.spec\.ts$/;
/** A file that the unit or the fixture tests are to run. */
const isTestFile = (path: string) => TEST_FILE.test(path) && !BROWSER_SPEC.test(path);

export type TestProject = 'unit' | 'fixtures' | 'browser';

const projectOf = (path: string): TestProject => {
  if (BROWSER_SPEC.test(path)) return 'browser';
  return /(^|\/)test\/fixtures\//.test(path) ? 'fixtures' : 'unit';
};

/**
 * The test files that must run, each with the fewest cases it must list and pass, generated ones
 * included. Cases may be added without an edit here; taking one away needs its figure lowered.
 */
export const REQUIRED_CASES: Record<string, number> = {
  'e2e/admin.spec.ts': 2,
  'e2e/admission.spec.ts': 1,
  'e2e/cards.spec.ts': 3,
  'e2e/clear.spec.ts': 10,
  'e2e/completion.spec.ts': 8,
  'e2e/download.spec.ts': 9,
  'e2e/drawing.spec.ts': 7,
  'e2e/explain.spec.ts': 8,
  'e2e/graph-fill.spec.ts': 5,
  'e2e/graph-menu.spec.ts': 4,
  'e2e/graph-panel.spec.ts': 3,
  'e2e/graph-style.spec.ts': 2,
  'e2e/history.spec.ts': 15,
  'e2e/hostile-2b.spec.ts': 5,
  'e2e/index-create.spec.ts': 6,
  'e2e/indexes.spec.ts': 8,
  'e2e/keyboard-2b.spec.ts': 9,
  'e2e/overview.spec.ts': 2,
  'e2e/params.spec.ts': 12,
  'e2e/plan.spec.ts': 4,
  'e2e/pin.spec.ts': 7,
  'e2e/refresh.spec.ts': 2,
  'e2e/saved.spec.ts': 14,
  'e2e/schema.spec.ts': 17,
  'e2e/shell.spec.ts': 3,
  'e2e/app.spec.ts': 3,
  'e2e/console.spec.ts': 48,
  'e2e/deadline.spec.ts': 2,
  'e2e/editor.spec.ts': 11,
  'e2e/keyboard.spec.ts': 4,
  'e2e/frame.spec.ts': 1,
  'e2e/graph.spec.ts': 19,
  'e2e/graph-note.spec.ts': 6,
  'e2e/graph-life.spec.ts': 7,
  'e2e/graph-engine.spec.ts': 1,
  'e2e/health.spec.ts': 1,
  'e2e/highlight.spec.ts': 9,
  'e2e/hostile.spec.ts': 6,
  'e2e/limits.spec.ts': 2,
  'e2e/load.spec.ts': 1,
  'e2e/resend.spec.ts': 5,
  'e2e/run.spec.ts': 2,
  'e2e/shapes.spec.ts': 11,
  'e2e/states-app.spec.ts': 2,
  'e2e/states.spec.ts': 3,
  'e2e/stop.spec.ts': 2,
  'e2e/stream.spec.ts': 3,
  'e2e/tabs.spec.ts': 2,
  'apps/browser/test/controller.test.ts': 87,
  'apps/browser/test/create-draft.test.ts': 3,
  'apps/browser/test/csv.test.ts': 55,
  'apps/browser/test/download-json.test.ts': 27,
  'apps/browser/test/details.test.ts': 41,
  'apps/browser/test/drawn.test.ts': 19,
  'apps/browser/test/drop-question.test.ts': 6,
  'apps/browser/test/explain.test.ts': 40,
  'apps/browser/test/graph-details.test.ts': 6,
  'apps/browser/test/graph-hide.test.ts': 7,
  'apps/browser/test/graph-live.test.ts': 4,
  'apps/browser/test/graph-seats.test.ts': 1,
  'apps/browser/test/graph-text.test.ts': 3,
  'apps/browser/test/graph-view.test.ts': 16,
  'apps/browser/test/history.test.ts': 25,
  'apps/browser/test/index-jobs.test.ts': 11,
  'apps/browser/test/index-notes.test.ts': 5,
  'apps/browser/test/indexes.test.ts': 10,
  'apps/browser/test/job-reads.test.ts': 3,
  'apps/browser/test/json.test.ts': 24,
  'apps/browser/test/label-colours.test.ts': 13,
  'apps/browser/test/overview-times.test.ts': 1,
  'apps/browser/test/overview.test.ts': 21,
  'apps/browser/test/params.test.ts': 129,
  'apps/browser/test/plan-tree.test.ts': 24,
  'apps/browser/test/plan-view.test.ts': 11,
  'apps/browser/test/recall.test.ts': 8,
  'apps/browser/test/refresh-due.test.ts': 4,
  'apps/browser/test/refresh.test.ts': 34,
  'apps/browser/test/saved.test.ts': 67,
  'apps/browser/test/schema-chips.test.ts': 1,
  'apps/browser/test/schema.test.ts': 35,
  'apps/browser/test/shorten.test.ts': 4,
  'apps/browser/test/statement.test.ts': 30,
  'apps/browser/test/style-unkept.test.ts': 5,
  'apps/browser/test/value.test.ts': 68,
  'apps/browser/test/views.test.ts': 17,
  'apps/browser/test/words.test.ts': 115,
  'packages/client/test/admin.test.ts': 202,
  'packages/client/test/cancel.test.ts': 41,
  'packages/client/test/client.test.ts': 90,
  'packages/client/test/execute.test.ts': 79,
  'packages/client/test/handle.test.ts': 2,
  'packages/client/test/lifetime.test.ts': 60,
  'packages/client/test/limits.test.ts': 65,
  'packages/client/test/lines.test.ts': 11,
  'packages/client/test/metrics.test.ts': 54,
  'packages/client/test/outcome.test.ts': 76,
  'packages/client/test/request.test.ts': 13,
  'packages/client/test/schema.test.ts': 46,
  'packages/client/test/slots.test.ts': 25,
  'packages/client/test/stop.test.ts': 111,
  'packages/client/test/worker.test.ts': 8,
  'packages/graph-view/test/graph.test.ts': 9,
  'packages/graph-view/test/ink.test.ts': 1,
  'packages/graph-view/test/interrupted.test.ts': 1,
  'packages/graph-view/test/label.test.ts': 5,
  'packages/graph-view/test/layout.test.ts': 22,
  'packages/graph-view/test/limits.test.ts': 12,
  'packages/graph-view/test/model.test.ts': 23,
  'packages/graph-view/test/spread.test.ts': 7,
  'packages/graph-view/test/wheel.test.ts': 3,
  'packages/language/test/complete.test.ts': 101,
  'packages/language/test/completion.test.ts': 15,
  'packages/language/test/tokens.test.ts': 26,
  'packages/wire/test/cells.test.ts': 144,
  'packages/wire/test/documents.test.ts': 23,
  'packages/wire/test/entities.test.ts': 23,
  'packages/wire/test/fixtures/cells.test.ts': 203,
  'packages/wire/test/fixtures/lists.test.ts': 14,
  'packages/wire/test/plan.test.ts': 13,
  'packages/wire/test/query-handle.test.ts': 2,
  'packages/wire/test/reader.test.ts': 63,
  'packages/wire/test/request.test.ts': 71,
  'packages/wire/test/response.test.ts': 45,
  'packages/wire/test/shape.test.ts': 15,
  'packages/wire/test/stream.test.ts': 35,
  'packages/wire/test/terminal.test.ts': 25,
  'scripts/test/altering.test.ts': 3,
  'scripts/test/big-stream.test.ts': 27,
  'scripts/test/boundaries.test.ts': 151,
  'scripts/test/checks.test.ts': 104,
  'scripts/test/closing.test.ts': 10,
  'scripts/test/colours.test.ts': 8,
  'scripts/test/content.test.ts': 113,
  'scripts/test/dev-proxy.test.ts': 10,
  'scripts/test/fixtures/client-states.test.ts': 54,
  'scripts/test/fixtures/client-versions.test.ts': 14,
  'scripts/test/fixtures/splitting.test.ts': 1,
  'scripts/test/forward.test.ts': 22,
  'scripts/test/guard.test.ts': 136,
  'scripts/test/holding.test.ts': 15,
  'scripts/test/load.test.ts': 60,
  'scripts/test/occupy.test.ts': 5,
  'scripts/test/outputs.test.ts': 12,
  'scripts/test/policy.test.ts': 93,
  'scripts/test/provenance.test.ts': 26,
  'scripts/test/resend-proxy.test.ts': 5,
  'scripts/test/server.test.ts': 50,
  'scripts/test/static-server.test.ts': 2,
  'test-page/test/show.test.ts': 55,
  'test-page/test/tally.test.ts': 12,
};

const required = (project: TestProject) =>
  Object.keys(REQUIRED_CASES).filter((path) => projectOf(path) === project);

/** A test file of any project, the browser one included, that the table has no line for. */
export function unlistedTestFiles(files: string[]): string[] {
  return files
    .filter((path) => TEST_FILE.test(path) && !(path in REQUIRED_CASES))
    .map((path) => `no line in the table of required cases: ${path}`);
}

/** The fixture tests that must run, whatever else there is. */
export const REQUIRED_FIXTURES = required('fixtures');

/** The benchmark case is in this file, and a run that leaves it out has one case fewer there. */
const FULL_SIZE_FILE = 'e2e/stream.spec.ts';

/**
 * Whether each required file of a project has its cases. `listed` and `passed` name the file of
 * every case listed and of every case passed.
 */
export function caseProblems(
  project: TestProject,
  listed: string[],
  passed: string[],
  fullSize = true,
): string[] {
  return required(project).flatMap((file) => {
    const left = fullSize || file !== FULL_SIZE_FILE ? 0 : 1;
    const least = (REQUIRED_CASES[file] ?? 0) - left;
    return Object.entries({ listed, passed }).flatMap(([what, files]) => {
      const count = files.filter((other) => other === file).length;
      return count < least ? [`${what} ${count} cases, not at least ${least}: ${file}`] : [];
    });
  });
}

/** What the test stages read for a switched-off test: the test files and the helpers beside them. */
export function scannedTestSources(files: string[]): string[] {
  return files.filter(
    (path) => /\.[cm]?[jt]sx?$/.test(path) && (isTestFile(path) || /(^|\/)test\//.test(path)),
  );
}

/**
 * Each test project takes the test files meant for it and nothing else, so that none runs in both;
 * `listed` is what each one takes.
 */
export function testFileProblems(
  files: string[],
  listed: { unit: string[]; fixtures: string[] },
): string[] {
  const tests = files.filter(isTestFile);
  return [
    ...(['unit', 'fixtures'] as const).flatMap((project) => {
      const own = tests.filter((path) => projectOf(path) === project);
      return [
        ...own
          .filter((path) => !listed[project].includes(path))
          .map((path) => `not run by the ${project} tests: ${path}`),
        ...listed[project]
          .filter((path) => !own.includes(path))
          .map((path) => `run by the ${project} tests, but not meant for them: ${path}`),
      ];
    }),
    ...REQUIRED_FIXTURES.filter((path) => !listed.fixtures.includes(path)).map(
      (path) => `required, not listed: ${path}`,
    ),
  ];
}

/**
 * The JSON cases of the server's wire corpus, each of which one test decodes, refuses, or names as
 * one the browser does not read.
 */
export const CORPUS_CASES = 154;
const CORPUS_TEST =
  /\/test\/fixtures\/cells\.test\.ts: fixture cells > (?:decodes (\S+)|refuses (\S+) as \S+|leaves (\S+) unread)$/;

export function corpusProblems(ids: string[], results: TestResult[]): string[] {
  const decoded = results
    .filter(({ status }) => status === 'passed')
    .map(({ name }) => CORPUS_TEST.exec(name))
    .map((found) => found?.[1] ?? found?.[2] ?? found?.[3]);
  return [
    ...(ids.length === CORPUS_CASES
      ? []
      : [`the corpus has ${ids.length} JSON cases, not ${CORPUS_CASES}`]),
    ...ids
      .filter((id) => decoded.filter((other) => other === id).length !== 1)
      .map((id) => `not decoded, refused or left once: ${id}`),
  ];
}

/**
 * What the full-size case must have left behind for the run to have measured it. The figures are
 * written out here, apart from the case that uses them.
 */
export function fullRecordProblems(record: unknown, startedMs: number): string[] {
  const { startedAt, state, rows, bytes, settleMs, longestTaskMs } = (record ?? {}) as Record<
    string,
    unknown
  >;
  const within = (figure: unknown, limit: (ms: number) => boolean) =>
    typeof figure === 'number' && figure >= 0 && limit(figure);
  const wrong: [boolean, string][] = [
    [Date.parse(String(startedAt)) >= startedMs, `not of this run: started ${startedAt}`],
    [state === 'asserted', `state ${state}`],
    [rows === 9_999 && bytes === 52_428_800, `${rows} rows in ${bytes} bytes`],
    [within(settleMs, (ms) => ms < 5_000), `settled after ${settleMs} ms`],
    [within(longestTaskMs, (ms) => ms <= 200), `a task of ${longestTaskMs} ms`],
  ];
  return wrong.filter(([right]) => !right).map(([, what]) => `full-size measurement: ${what}`);
}

/** Every listed test must be there once, with one result, passed; nothing else may run. */
export function testReportProblems(listed: string[], results: TestResult[]): string[] {
  const problems = results
    .filter((result) => result.status !== 'passed')
    .map((result) => `${result.status}: ${result.name}`);
  const count = (names: string[], name: string) => names.filter((other) => other === name).length;
  const ran = results.map((result) => result.name);
  for (const name of new Set([...listed, ...ran])) {
    if (count(listed, name) !== 1 || count(ran, name) !== 1) {
      problems.push(`listed ${count(listed, name)}, ran ${count(ran, name)}: ${name}`);
    }
  }
  return problems;
}

export interface BrowserSuite {
  title: string;
  suites?: BrowserSuite[];
  specs?: {
    title: string;
    tests: { expectedStatus: string; results: { status: string }[] }[];
  }[];
}

/** The tests of a Playwright report: passed only if meant to pass, run once, and passed. */
export function browserResults(suites: BrowserSuite[], path: string[] = []): TestResult[] {
  return suites.flatMap((suite) => {
    const here = [...path, suite.title];
    const own = (suite.specs ?? []).flatMap((spec) =>
      spec.tests.map(({ expectedStatus, results }) => {
        const ran = results.map((result) => result.status).join(', ') || 'not run';
        const passed = expectedStatus === 'passed' && ran === 'passed';
        const status = passed ? 'passed' : `expected ${expectedStatus}, ${ran}`;
        return { name: [...here, spec.title].join(' > '), status };
      }),
    );
    return [...own, ...browserResults(suite.suites ?? [], here)];
  });
}

/** Spec files that must run whatever else there is, by name. */
const REQUIRED_SPECS = required('browser').map((path) => path.slice('e2e/'.length));

/** The spec files of the workspace and those Playwright lists must be the same, by name. */
export function specProblems(present: string[], listed: string[]): string[] {
  const wanted = [...new Set([...REQUIRED_SPECS, ...present])];
  return [
    ...wanted.filter((file) => !listed.includes(file)).map((file) => `spec not run: ${file}`),
    ...listed.filter((file) => !present.includes(file)).map((file) => `unknown spec: ${file}`),
  ];
}

/** The tag of the browser case that is a benchmark, and may be left out of a partial run. */
export const FULL_SIZE = '@full-size';

/** What allows the full-size case to run; without it the case fails. */
export const FULL_SIZE_ALLOWED = 'GRAX_FULL_SIZE_BENCHMARK';
export const STREAM_SMALL = 'stream.spec.ts > the small stream is read right and measured';
export const STREAM_FULL = 'stream.spec.ts > the full stream is read right and measured';

/** Both stream cases must be there, and leaving out takes exactly the full one. */
export function streamProblems(all: string[], listed: string[], fullSize: boolean): string[] {
  const missing = [STREAM_SMALL, STREAM_FULL].filter(
    (name) => all.filter((other) => other === name).length !== 1,
  );
  const wanted = fullSize ? all : all.filter((name) => name !== STREAM_FULL);
  return [
    ...missing.map((name) => `not listed once: ${name}`),
    ...(listed.join('\n') === wanted.join('\n') ? [] : ['not the tests asked for would run']),
  ];
}

/** What the gate was asked to do; anything else, and a whole run that does not say so, throws. */
export function gateChoice(args: string[], stages: string[]) {
  const only = args[0] === '--only' ? args[1] : undefined;
  const more = args.slice(only === undefined ? 0 : 2);
  const usage = `usage: pnpm gate --full-size, or pnpm gate --only <${stages.join('|')}>; browser takes --full-size or --without-full-size, the others nothing`;
  if (args.length === 0) {
    throw new Error(
      `a whole run holds a benchmark, the full-size stream measurement, which must be allowed first: then \`pnpm gate --full-size\`\n${usage}`,
    );
  }
  const taken =
    only === undefined
      ? ['--full-size']
      : only === 'browser'
        ? ['--full-size', '--without-full-size']
        : [];
  const fits =
    taken.length === 0
      ? more.length === 0 && stages.includes(only ?? '')
      : more.length === 1 && taken.includes(more[0] ?? '');
  if (!fits) throw new Error(usage);
  return { only, fullSize: more[0] === '--full-size' };
}

/** The stages of a whole gate run, in order. */
export const GATE = [
  'install',
  'format',
  'lint',
  'types',
  'unit',
  'fixtures',
  'build',
  'size',
  'licences',
  'browser',
];

export interface StageResult {
  stage: string;
  count: number;
  seconds: number;
}

/** What a whole run records; anything short of every stage, in order, with work done, throws. */
export function gateSummary(commit: string, stages: StageResult[]) {
  const ran = stages.map(({ stage }) => stage).join(' ');
  if (ran !== GATE.join(' ')) throw new Error(`not every stage ran in order: ${ran}`);
  const idle = stages.filter(({ count }) => !(count > 0));
  if (idle.length > 0) throw new Error(`checked nothing: ${idle.map((s) => s.stage).join(' ')}`);
  // A whole run is made only with the benchmark in it.
  return { commit, fullSizeStream: 'included', stages };
}

/** What has to be committed before the browser stage can name the server it built. */
export function uncommittedServer(changes: string[]): string[] {
  if (changes.length === 0) return [];
  const why =
    'The browser stage builds the database server from this checkout and records its commit, so ' +
    'the Rust files may hold no uncommitted change. Commit or set aside these first, or run ' +
    '`pnpm exec playwright test --grep-invert @full-size` for a run that does not count:';
  return [why, ...changes];
}

/** The script a built page starts with. */
export function entryScript(html: string): string | undefined {
  return /<script type="module"[^>]* src="\/(assets\/[^"]+\.js)"/.exec(html)?.[1];
}
