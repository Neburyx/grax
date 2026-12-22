import { describe, expect, it } from 'vitest';
import {
  entryScript,
  inventoryDifference,
  testDisablers,
  testReportProblems,
  trackedBuildOutput,
  unsupportedSources,
} from '../checks.ts';
import { STAGES } from '../stages.ts';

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
  ]);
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
  it.each(['skip', 'skipIf', 'runIf', 'todo', 'only', 'fails', 'fixme'])(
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
