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

/** Every listed test must appear once in the results, as passed, and nothing else may. */
export function testReportProblems(listed: string[], results: TestResult[]): string[] {
  const problems = results
    .filter((result) => result.status !== 'passed')
    .map((result) => `${result.status}: ${result.name}`);
  const count = (names: string[], name: string) => names.filter((other) => other === name).length;
  const ran = results.map((result) => result.name);
  for (const name of new Set([...listed, ...ran])) {
    if (count(listed, name) !== count(ran, name)) {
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
  'frame.spec.ts',
  'health.spec.ts',
  'load.spec.ts',
  'run.spec.ts',
  'shapes.spec.ts',
];

/** The spec files of the workspace and those Playwright lists must be the same, by name. */
export function specProblems(present: string[], listed: string[]): string[] {
  const wanted = [...new Set([...REQUIRED_SPECS, ...present])];
  return [
    ...wanted.filter((file) => !listed.includes(file)).map((file) => `spec not run: ${file}`),
    ...listed.filter((file) => !present.includes(file)).map((file) => `unknown spec: ${file}`),
  ];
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
  return { commit, stages };
}

/** What has to be committed before the browser stage can name the server it built. */
export function uncommittedServer(changes: string[]): string[] {
  if (changes.length === 0) return [];
  const why =
    'The browser stage builds the database server from this checkout and records its commit, so ' +
    'the Rust files may hold no uncommitted change. Commit or set aside these first, or run ' +
    '`pnpm exec playwright test` for a run that does not count:';
  return [why, ...changes];
}

/** The script a built page starts with. */
export function entryScript(html: string): string | undefined {
  return /<script type="module"[^>]* src="\/(assets\/[^"]+\.js)"/.exec(html)?.[1];
}
