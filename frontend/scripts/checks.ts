import { bare, type Node, propertyName, syntaxNodes } from './source.ts';

const BUILT = /^target\/|(^|\/)node_modules\/|\.tsbuildinfo$/;
const BUILT_FRONTEND = /^frontend\/(.*\/)?(dist|build|coverage|test-results|playwright-report)\//;
const DISABLERS = new Set(['skip', 'skipIf', 'runIf', 'todo', 'only', 'fail', 'fails', 'fixme']);
const TEST_APIS = ['it', 'test', 'describe', 'suite'];
const HOOKS = ['beforeEach', 'afterEach'];
const UNSUPPORTED = /\.([cm]?[jt]sx?|vue|svelte|astro|mdx)$/i;
const SUPPORTED = /\.[cm]?[jt]s$/;

/** Script files that the checks cannot read. */
export function unsupportedSources(paths: string[]): string[] {
  return paths.filter((path) => UNSUPPORTED.test(path) && !SUPPORTED.test(path));
}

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
/** The fixture tests that must run, whatever else there is. */
export const REQUIRED_FIXTURES = [
  'packages/wire/test/fixtures/cells.test.ts',
  'packages/wire/test/fixtures/lists.test.ts',
  'scripts/test/fixtures/client-states.test.ts',
  'scripts/test/fixtures/client-versions.test.ts',
  'scripts/test/fixtures/splitting.test.ts',
];

/** A file that the unit or the fixture tests are to run. */
const isTestFile = (path: string) => TEST_FILE.test(path) && !BROWSER_SPEC.test(path);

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
  const meant = (path: string) => (/(^|\/)test\/fixtures\//.test(path) ? 'fixtures' : 'unit');
  const tests = files.filter(isTestFile);
  return [
    ...(['unit', 'fixtures'] as const).flatMap((project) => {
      const own = tests.filter((path) => meant(path) === project);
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

/** The JSON cases of the server's wire corpus, each of which one test decodes or refuses. */
export const CORPUS_CASES = 134;
const CORPUS_TEST =
  /\/test\/fixtures\/cells\.test\.ts: fixture cells > (?:decodes (\S+)|refuses (\S+) as \S+)$/;

export function corpusProblems(ids: string[], results: TestResult[]): string[] {
  const decoded = results
    .filter(({ status }) => status === 'passed')
    .map(({ name }) => CORPUS_TEST.exec(name))
    .map((found) => found?.[1] ?? found?.[2]);
  return [
    ...(ids.length === CORPUS_CASES
      ? []
      : [`the corpus has ${ids.length} JSON cases, not ${CORPUS_CASES}`]),
    ...ids
      .filter((id) => decoded.filter((other) => other === id).length !== 1)
      .map((id) => `not decoded or refused once: ${id}`),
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

/** Spec files that must run whatever else there is. */
const REQUIRED_SPECS = [
  'admission.spec.ts',
  'deadline.spec.ts',
  'frame.spec.ts',
  'health.spec.ts',
  'limits.spec.ts',
  'load.spec.ts',
  'run.spec.ts',
  'shapes.spec.ts',
  'states.spec.ts',
  'stop.spec.ts',
  'stream.spec.ts',
];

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
