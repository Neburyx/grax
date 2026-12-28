import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join, matchesGlob } from 'node:path';
import { describe, expect, it } from 'vitest';
import config from '../../vitest.config.ts';
import {
  browserResults,
  caseProblems,
  corpusProblems,
  entryScript,
  fullRecordProblems,
  GATE,
  gateChoice,
  gateSummary,
  inventoryDifference,
  isCode,
  isSource,
  isTypeSource,
  needsProject,
  REQUIRED_CASES,
  STREAM_FULL,
  STREAM_SMALL,
  scannedTestSources,
  specProblems,
  streamProblems,
  type TestProject,
  testDisablers,
  testFileProblems,
  testReportProblems,
  trackedBuildOutput,
  uncommittedServer,
  unlistedTestFiles,
  unsupportedSources,
} from '../checks.ts';
import { REPOSITORY } from '../repository.ts';
import { STAGES } from '../stages.ts';
import { wholeRun } from '../summary.ts';

it('has these stages, in this order', () => {
  expect(STAGES.map(([name]) => name)).toEqual([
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
  ]);
  expect(GATE).toEqual(STAGES.map(([name]) => name));
});

describe('the summary of a run', () => {
  const all = GATE.map((stage) => ({ stage, count: 1, seconds: 0 }));

  it.each([
    ['a stage short', all.slice(0, -1)],
    ['another order', [...all].reverse()],
    ['a stage twice', [...all, all[0] as (typeof all)[number]]],
    ['a stage that checked nothing', all.map((each, at) => ({ ...each, count: at ? 1 : 0 }))],
  ])('is not written for %s', (_, stages) => {
    expect(() => gateSummary('c', stages)).toThrow();
  });
});

describe('browser report', () => {
  const report = (expectedStatus: string, ...statuses: string[]) => [
    {
      title: 'a.spec.ts',
      suites: [
        {
          title: 'group',
          specs: [
            {
              title: 'x',
              tests: [{ expectedStatus, results: statuses.map((status) => ({ status })) }],
            },
          ],
        },
      ],
    },
  ];
  const problems = (suites: ReturnType<typeof report>) =>
    testReportProblems(['a.spec.ts > group > x'], browserResults(suites));

  it('accepts a test that was meant to pass and did, once', () => {
    expect(problems(report('passed', 'passed'))).toEqual([]);
  });

  it.each<[string, string, string[]]>([
    ['an expected failure', 'failed', ['failed']],
    ['a skip', 'skipped', ['skipped']],
    ['a failure', 'passed', ['failed']],
    ['a retry', 'passed', ['failed', 'passed']],
    ['a test not run', 'passed', []],
  ])('refuses %s', (_, expected, statuses) => {
    expect(problems(report(expected, ...statuses))).not.toEqual([]);
  });
});

it('runs both stream cases, or all but exactly the full one', () => {
  const all = ['a', STREAM_SMALL, STREAM_FULL];
  const left = ['a', STREAM_SMALL];
  expect(streamProblems(all, all, true)).toEqual([]);
  expect(streamProblems(all, left, false)).toEqual([]);
  for (const listed of [all, ['a', STREAM_FULL], [STREAM_SMALL], [...left, 'b']]) {
    expect(streamProblems(all, listed, false)).toEqual(['not the tests asked for would run']);
  }
  expect(streamProblems(all, left, true)).toEqual(['not the tests asked for would run']);
  expect(streamProblems(left, left, false)).toEqual([`not listed once: ${STREAM_FULL}`]);
  expect(streamProblems(['a'], ['a'], true)).toHaveLength(2);
});

const CELLS_TEST = '/w/packages/wire/test/fixtures/cells.test.ts';
const ids = Array.from({ length: 154 }, (_, at) => `cell.c${at}`);
const decoded = ids.map((id, at) => ({
  name: `${CELLS_TEST}: fixture cells > ${[`decodes ${id}`, `refuses ${id} as syntax`, `leaves ${id} unread`][at % 3]}`,
  status: 'passed',
}));

it('asks for every case of the corpus to be decoded, refused or left once, and for 154', () => {
  expect(corpusProblems(ids, decoded)).toEqual([]);
  const missed = ['not decoded, refused or left once: cell.c0'];
  const [first = { name: '', status: '' }, ...rest] = decoded;
  for (const results of [
    rest,
    [...decoded, first],
    [{ ...first, status: 'skipped' }, ...rest],
    [{ ...first, name: first.name.replace('cells.test', 'other.test') }, ...rest],
    [{ ...first, name: first.name.replace('decodes', 'writes') }, ...rest],
  ]) {
    expect(corpusProblems(ids, results)).toEqual(missed);
  }
  expect(corpusProblems(ids.slice(1), decoded)).toEqual(['the corpus has 153 JSON cases, not 154']);
});

const fixtures = [
  'packages/wire/test/fixtures/cells.test.ts',
  'packages/wire/test/fixtures/lists.test.ts',
  'scripts/test/fixtures/client-states.test.ts',
  'scripts/test/fixtures/client-versions.test.ts',
  'scripts/test/fixtures/splitting.test.ts',
];
const unit = 'packages/wire/test/a.test.ts';
const listed = { unit: [unit], fixtures };

it('asks for every test file to be run by the project meant for it', () => {
  const others = ['e2e/run.spec.ts', 'e2e/served.ts', 'packages/wire/test/text.ts'];
  expect(testFileProblems([...fixtures, unit, ...others], listed)).toEqual([]);
  for (const file of [
    'packages/wire/test/b.test.mts',
    'packages/wire/test/b.test.ts',
    'packages/wire/test/fixtures/b.test.ts',
    'packages/wire/src/b.spec.ts',
    'e2e/b.spec.js',
    'e2e/b.test.ts',
    'e2e/deeper/b.spec.ts',
  ]) {
    expect(testFileProblems([...fixtures, unit, file], listed)).toHaveLength(1);
  }
});

it('refuses a test file that a project takes and is not meant for', () => {
  const [fixture = ''] = fixtures;
  const both = { ...listed, unit: [unit, fixture] };
  expect(testFileProblems([...fixtures, unit], both)).toEqual([
    `run by the unit tests, but not meant for them: ${fixture}`,
  ]);
});

it('reads for switched-off tests every test file, however it is written, and the helpers', () => {
  const read = [
    'scripts/test/a.test.mts',
    'packages/wire/src/a.spec.js',
    'test-page/test/a.test.tsx',
    'packages/wire/test/text.ts',
    'packages/wire/test/fixtures/documents.ts',
  ];
  const others = [
    'e2e/run.spec.ts',
    'packages/wire/src/index.ts',
    'packages/wire/test/tsconfig.json',
    'test-page/src/main.ts',
  ];
  expect(scannedTestSources([...read, ...others])).toEqual(read);
});

it.each(fixtures)('asks for %s whether it is there or not', (gone) => {
  const rest = fixtures.filter((file) => file !== gone);
  expect(testFileProblems([...rest, unit], { ...listed, fixtures: rest })).toEqual([
    `required, not listed: ${gone}`,
  ]);
});

it('asks for each listed test once, with one result', () => {
  const passed = { name: 'a', status: 'passed' };
  expect(testReportProblems(['a'], [passed])).toEqual([]);
  expect(testReportProblems(['a', 'a'], [passed, passed])).toEqual(['listed 2, ran 2: a']);
});

const record = {
  startedAt: '2026-01-01T00:00:01.000Z',
  state: 'asserted',
  rows: 9_999,
  bytes: 52_428_800,
  settleMs: 4_999.9,
  longestTaskMs: 200,
};
const started = Date.parse('2026-01-01T00:00:00.000Z');

it('takes a full-size record of this run that is within both limits', () => {
  expect(fullRecordProblems(record, started)).toEqual([]);
});

it.each<[string, object | undefined]>([
  ['of an earlier run', { ...record, startedAt: '2025-12-31T23:59:59.999Z' }],
  ['not asserted', { ...record, state: 'failed' }],
  ['incomplete', { ...record, state: 'incomplete' }],
  ['of other rows', { ...record, rows: 399 }],
  ['of other bytes', { ...record, bytes: 2_097_152 }],
  ['settled too late', { ...record, settleMs: 5_000 }],
  ['with a task too long', { ...record, longestTaskMs: 200.1 }],
  ['with no settled time', { ...record, settleMs: undefined }],
])('refuses a record %s', (_, wrong) => {
  expect(fullRecordProblems(wrong, started)).toHaveLength(1);
});

it('refuses a run that left no record', () => {
  expect(fullRecordProblems(undefined, started)).toHaveLength(5);
});

const STAGE_NAMES = ['install', 'lint', 'browser'];
it.each<[string[], string | undefined, boolean]>([
  [['--full-size'], undefined, true],
  [['--only', 'lint'], 'lint', false],
  [['--only', 'browser', '--full-size'], 'browser', true],
  [['--only', 'browser', '--without-full-size'], 'browser', false],
])('takes %j', (args, only, fullSize) => {
  expect(gateChoice(args, STAGE_NAMES)).toEqual({ only, fullSize });
});

it.each([
  [['--without-full-size']],
  [['--only']],
  [['--only', 'nothing']],
  [['--only', 'browser']],
  [['--only', 'browser', '--full-size', '--full-size']],
  [['--only', 'browser', '--fullsize']],
  [['--only', 'lint', '--full-size']],
  [['--only', 'lint', '--without-full-size']],
  [['--full-size', '--only', 'lint']],
])('refuses %j', (args) => {
  expect(() => gateChoice(args, STAGE_NAMES)).toThrow(/^usage: /);
});

it('refuses a whole run that does not say it takes the benchmark, and says why', () => {
  expect(() => gateChoice([], STAGE_NAMES)).toThrow(/benchmark.*allowed first.*--full-size/s);
});

it('asks for every spec file to be listed, and for those that must be there', () => {
  const names = [
    'admin',
    'admission',
    'app',
    'cards',
    'clear',
    'completion',
    'console',
    'deadline',
    'download',
    'drawing',
    'editor',
    'explain',
    'frame',
    'graph',
    'graph-engine',
    'graph-fill',
    'graph-life',
    'graph-menu',
    'graph-note',
    'graph-panel',
    'graph-style',
    'health',
    'history',
    'highlight',
    'hostile',
    'hostile-2b',
    'index-create',
    'indexes',
    'keyboard',
    'keyboard-2b',
    'limits',
    'load',
    'overview',
    'params',
    'pin',
    'plan',
    'refresh',
    'resend',
    'run',
    'saved',
    'schema',
    'shapes',
    'shell',
    'states',
    'states-app',
    'stop',
    'stream',
    'tabs',
  ];
  const both = names.map((name) => `${name}.spec.ts`);
  expect(specProblems(both, both)).toEqual([]);
  for (const gone of both) {
    const rest = both.filter((name) => name !== gone);
    expect(specProblems(rest, rest)).toHaveLength(1);
  }
  expect(specProblems([...both, 'x.spec.ts'], both)).toEqual(['spec not run: x.spec.ts']);
  expect(specProblems(both, [...both, 'y.spec.ts'])).toEqual(['unknown spec: y.spec.ts']);
});

describe('the record of a whole run', () => {
  const stages = GATE.map((stage) => ({ stage, count: 1, seconds: 0 }));
  type Now = { head: string; outside: string[] };
  /** A run over an old summary, with the checkout changed before it and during it. */
  const run = (before: Partial<Now>, during: Partial<Now> = {}) => {
    const results = join(REPOSITORY, 'target/frontend/test-results');
    mkdirSync(results, { recursive: true });
    const summary = join(mkdtempSync(join(results, 'summary-')), 'summary.json');
    writeFileSync(summary, 'old');
    const now: Now = { head: 'c', outside: [], ...before };
    const read = () => (existsSync(summary) ? readFileSync(summary, 'utf8') : 'none');
    try {
      const record = wholeRun(summary, { head: () => now.head, outside: () => now.outside });
      Object.assign(now, during);
      record(stages);
      return read();
    } catch (error) {
      return `${read()}: ${(error as Error).message}`;
    } finally {
      rmSync(join(summary, '..'), { recursive: true });
    }
  };

  it('replaces the old one', () => {
    expect(JSON.parse(run({}))).toEqual({ commit: 'c', fullSizeStream: 'included', stages });
  });

  it.each<[string, Partial<Now>, Partial<Now>, RegExp]>([
    ['a change outside before it, gone later', { outside: ['?? a.md'] }, { outside: [] }, /a\.md/],
    ['a change outside during it', {}, { outside: [' M b.md'] }, /b\.md/],
    ['another commit', {}, { head: 'd' }, /another commit/],
  ])('leaves none after %s', (_, before, during, said) => {
    const left = run(before, during);
    expect(left).toMatch(/^none: /);
    expect(left).toMatch(said);
  });
});

it('asks for the server files to be committed, naming them', () => {
  expect(uncommittedServer([])).toEqual([]);
  expect(uncommittedServer([' M crates/a.rs'])).toHaveLength(2);
});

describe('tracked build output', () => {
  it('names built files and no source', () => {
    const built = [
      'target/debug/x',
      'frontend/node_modules/a/b.js',
      'frontend/dist/app.js',
      'frontend/packages/wire/coverage/lcov.info',
      'frontend/test-results/report.json',
      'frontend/tsconfig.tsbuildinfo',
    ];
    const source = ['frontend/scripts/gate.ts', 'crates/a/src/build/mod.rs', 'spec/target.md'];
    expect(trackedBuildOutput([...built, ...source])).toEqual(built);
  });
});

describe('inventory difference', () => {
  it('reports new, changed and deleted files only', () => {
    const before = new Map([
      ['same', '1:1'],
      ['edited', '1:1'],
      ['gone', '1:1'],
    ]);
    const after = new Map([
      ['same', '1:1'],
      ['edited', '1:2'],
      ['added', '1:1'],
    ]);
    expect(inventoryDifference(before, after)).toEqual([
      'changed: edited',
      'deleted: gone',
      'new: added',
    ]);
  });
});

describe('unsupported sources', () => {
  it('names script formats the checks cannot read', () => {
    const refused = ['a.jsx', 'd.cjsx', 'e.vue', 'f.svelte', 'g.TS', 'h.TSX', 'i.Tsx', 'j.mdx'];
    const read = ['a.js', 'b.mjs', 'c.cts', 'd.d.ts', 'e.json', 'f.html', 'g.md', 'h/i.tsx'];
    expect(unsupportedSources([...refused, ...read])).toEqual(refused);
  });

  it('names every style sheet but plain CSS', () => {
    const refused = ['scss', 'sass', 'less', 'styl', 'stylus', 'pcss', 'postcss', 'sss', 'CSS'];
    const names = refused.map((kind) => `a.${kind}`);
    expect(unsupportedSources([...names, 'a.css', 'module.css'])).toEqual(names);
  });

  it('names a CSS Module, plain CSS or not', () => {
    const modules = ['a.module.css', 'b/a.MODULE.css', 'a.module.scss'];
    expect(unsupportedSources([...modules, 'editor.module.ts', 'a.module.json'])).toEqual(modules);
  });
});

describe('what each stage looks at', () => {
  const paths = [
    'apps/x/src/a.tsx',
    'packages/x/src/a.ts',
    'a.mjs',
    'a.json',
    'a.css',
    'apps/x/index.html',
    'a.jsx',
    'a.png',
    'a.tsx.orig',
  ];

  it.each([
    ['format and lint', isSource, paths.slice(0, 6)],
    [
      'the boundaries',
      isCode,
      ['apps/x/src/a.tsx', 'packages/x/src/a.ts', 'a.mjs', 'a.css', 'apps/x/index.html'],
    ],
    ['the types', isTypeSource, ['apps/x/src/a.tsx', 'packages/x/src/a.ts']],
  ])('for %s', (_, takes, taken) => {
    expect(paths.filter(takes)).toEqual(taken);
  });

  it('asks a TypeScript project of each package and application, and of no other folder', () => {
    const asked = ['packages/x/package.json', 'apps/x/package.json'];
    const others = [
      'package.json',
      'apps/x/sub/package.json',
      'apps/package.json',
      'apps/x/a.json',
    ];
    expect([...asked, ...others].filter(needsProject)).toEqual(asked);
  });
});

describe('test disablers', () => {
  it.each(['skip', 'skipIf', 'runIf', 'todo', 'only', 'fail', 'fails', 'fixme'])(
    'finds .%s',
    async (name) => {
      expect(await testDisablers('a.ts', `it.${name}('x', () => {});`)).toEqual([`a.ts: .${name}`]);
    },
  );

  it.each([
    "const modifier = 'fails'; it[modifier]('x', () => {});",
    'test[name].each([1])(0, () => {});',
    "describe.concurrent[name]('x', () => {});",
    "it('x', (context) => context[name]());",
    "it.for([1])('x', (value, context) => context[name]());",
    'beforeEach((ctx) => ctx.task[name]);',
    "it('x', ({ [name]: run }) => run());",
    'const { [name]: run } = it;',
    "it('a', (c) => c[name]); it('b', () => c[name]);",
  ])('refuses a computed test member: %s', async (source) => {
    expect(await testDisablers('a.ts', source)).toEqual(['a.ts: computed test member']);
  });

  it.each([
    'const { only } = it;',
    "it('x', ({ skip }) => skip());",
    "const { 'fails': broken } = test;",
  ])('finds a destructured disabler: %s', async (source) => {
    expect(await testDisablers('a.ts', source)).toHaveLength(1);
  });

  it.each([
    "it('x', () => rows[index][key]);",
    "it.each(table)('x', (row) => row[key]);",
    'const { [key]: value } = data;',
    "it('a', (context) => 0); it.each(rows)('b', ({ context, key }) => context[key]);",
  ])('allows computed access on data: %s', async (source) => {
    expect(await testDisablers('a.ts', source)).toEqual([]);
  });

  it('ignores the same words as text', async () => {
    expect(await testDisablers('a.ts', "it('runs only once', () => 'it.skip');")).toEqual([]);
  });
});

describe('test report', () => {
  const passed = (name: string) => ({ name, status: 'passed' });

  it('accepts exactly the listed tests, all passed', () => {
    expect(testReportProblems(['a', 'b'], [passed('b'), passed('a')])).toEqual([]);
  });

  it.each([
    ['a test that did not run', ['a', 'b'], [passed('a')]],
    ['a test that was not listed', ['a'], [passed('a'), passed('b')]],
    ['a test that ran twice', ['a'], [passed('a'), passed('a')]],
    ['a skipped test', ['a'], [{ name: 'a', status: 'skipped' }]],
  ])('refuses %s', (_, listed, results) => {
    expect(testReportProblems(listed, results)).not.toEqual([]);
  });
});

describe('entry script', () => {
  it('is the module script under assets', () => {
    const html = '<script type="module" crossorigin src="/assets/index-a1.js"></script>';
    expect(entryScript(html)).toBe('assets/index-a1.js');
    expect(entryScript('<script type="module" src="./main.ts"></script>')).toBeUndefined();
    expect(entryScript('<p>no script</p>')).toBeUndefined();
  });
});

describe('the fewest cases of each test file', () => {
  const fileOfProject: Record<TestProject, RegExp> = {
    unit: /^(?!e2e\/)(?!.*test\/fixtures\/)/,
    fixtures: /test\/fixtures\//,
    browser: /^e2e\//,
  };
  /** One entry for every case the table asks of a project. */
  const asked = (project: TestProject) =>
    Object.entries(REQUIRED_CASES)
      .filter(([file]) => fileOfProject[project].test(file))
      .flatMap(([file, cases]) => Array<string>(cases).fill(file));
  /** The same, with so many cases of one file taken away. */
  const without = (project: TestProject, file: string, cases = Number.POSITIVE_INFINITY) => {
    let left = cases;
    return asked(project).filter((other) => other !== file || left-- <= 0);
  };

  it.each<TestProject>(['unit', 'fixtures', 'browser'])('takes all of %s, and more', (project) => {
    const all = asked(project);
    expect(all.length).toBeGreaterThan(0);
    expect(caseProblems(project, all, all)).toEqual([]);
    expect(caseProblems(project, [...all, ...all], [...all, ...all])).toEqual([]);
  });

  it.each<[string, TestProject, string, number | undefined]>([
    ['a whole unit file', 'unit', 'packages/client/test/stop.test.ts', undefined],
    ['one case of a spec', 'browser', 'e2e/limits.spec.ts', 1],
    ['a generated group', 'fixtures', 'scripts/test/fixtures/client-states.test.ts', 39],
  ])('refuses a run without %s', (_, project, file, cases) => {
    const least = REQUIRED_CASES[file] ?? 0;
    const rest = without(project, file, cases);
    const found = least - Math.min(cases ?? least, least);
    expect(caseProblems(project, rest, rest)).toEqual([
      `listed ${found} cases, not at least ${least}: ${file}`,
      `passed ${found} cases, not at least ${least}: ${file}`,
    ]);
  });

  it('refuses a test file that has no line, whichever project would run it', () => {
    const added = [
      'packages/client/test/new.test.ts',
      'scripts/test/fixtures/new.test.ts',
      'e2e/new.spec.ts',
    ];
    const known = Object.keys(REQUIRED_CASES);
    expect(unlistedTestFiles([...known, 'e2e/page.ts', 'packages/client/test/harness.ts'])).toEqual(
      [],
    );
    expect(unlistedTestFiles([...known, ...added])).toEqual(
      added.map((path) => `no line in the table of required cases: ${path}`),
    );
  });

  it('refuses a case that is listed and did not pass', () => {
    const file = 'e2e/limits.spec.ts';
    const passed = without('browser', file, 1);
    expect(caseProblems('browser', asked('browser'), passed)).toHaveLength(1);
  });

  it('asks one case less of the stream spec when the full-size one is left out', () => {
    const file = 'e2e/stream.spec.ts';
    const one = without('browser', file, 1);
    expect(caseProblems('browser', one, one, false)).toEqual([]);
    expect(caseProblems('browser', one, one, true)).toHaveLength(2);
    const two = without('browser', file, 2);
    expect(caseProblems('browser', two, two, false)).toHaveLength(2);
  });
});

describe('the tests of an application', () => {
  const runs = (project: string, path: string) => {
    const found = config.test?.projects?.find(
      (entry) => typeof entry === 'object' && 'test' in entry && entry.test?.name === project,
    );
    const { include = [], exclude = [] } = (found as { test: Record<string, string[]> }).test;
    const matches = (glob: string) => matchesGlob(path, glob);
    return include.some(matches) && !exclude.some(matches);
  };

  it.each([
    ['apps/x/test/a.test.ts', true, false],
    ['apps/x/test/deep/a.test.ts', true, false],
    ['apps/x/test/fixtures/a.test.ts', false, true],
  ])('%s is run by one project', (path, unit, fixtures) => {
    expect([runs('unit', path), runs('fixtures', path)]).toEqual([unit, fixtures]);
  });
});
