import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import {
  browserResults,
  entryScript,
  GATE,
  gateChoice,
  gateSummary,
  inventoryDifference,
  STREAM_FULL,
  STREAM_SMALL,
  specProblems,
  streamProblems,
  testDisablers,
  testReportProblems,
  trackedBuildOutput,
  uncommittedServer,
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
  const both = ['frame', 'health', 'load', 'run', 'shapes', 'stream'].map(
    (name) => `${name}.spec.ts`,
  );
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
    const refused = ['a.jsx', 'b/c.tsx', 'd.cjsx', 'e.vue', 'f.svelte', 'g.TS'];
    const read = ['a.js', 'b.mjs', 'c.cts', 'd.d.ts', 'e.json', 'f.html', 'g.md'];
    expect(unsupportedSources([...refused, ...read])).toEqual(refused);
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
