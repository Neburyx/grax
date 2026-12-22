import { describe, expect, it } from 'vitest';
import { lockEntries, registryPackages } from '../packages.ts';
import {
  licenceProblems,
  managerProblems,
  manifestProblems,
  scriptProblems,
  settingsProblems,
  WORKSPACE_SETTINGS,
} from '../policy.ts';

const manifest = (json: Record<string, unknown>) => ({ path: 'package.json', json });
const licensed = (license: unknown, name = 'a') => ({ name, version: '1.0.0', license });

describe('manifests', () => {
  const own = manifest({ name: '@x/own' });

  it('accepts exact versions and workspace packages', () => {
    const dependencies = { a: '1.2.3', b: '1.0.0-rc.1', '@x/own': 'workspace:*' };
    expect(manifestProblems([own, manifest({ dependencies })])).toEqual([]);
  });

  it.each(['^1.0.0', '~1.0.0', '1.x', '*', 'latest', 'file:../a', 'workspace:*', 'npm:b@1.0.0'])(
    'refuses %s',
    (range) => {
      const kinds = ['dependencies', 'devDependencies', 'optionalDependencies', 'peerDependencies'];
      for (const kind of kinds) {
        expect(manifestProblems([own, manifest({ [kind]: { a: range } })])).toHaveLength(1);
      }
    },
  );

  it.each(['preinstall', 'install', 'postinstall', 'prepare'])('refuses its own %s', (script) => {
    expect(manifestProblems([manifest({ scripts: { [script]: 'x', test: 'x' } })])).toHaveLength(1);
  });

  it('refuses settings kept in a manifest', () => {
    expect(manifestProblems([manifest({ pnpm: {}, resolutions: {} })])).toHaveLength(2);
  });
});

describe('install settings', () => {
  it('accepts the reviewed text and a tracked lock', () => {
    expect(settingsProblems(['package.json'], WORKSPACE_SETTINGS, true)).toEqual([]);
  });

  it.each([
    ['a script allowed', [], WORKSPACE_SETTINGS.replace('false\n', 'true\n'), true],
    ['another setting', [], `${WORKSPACE_SETTINGS}dangerouslyAllowAllBuilds: true\n`, true],
    ['an .npmrc', ['.npmrc'], WORKSPACE_SETTINGS, true],
    ['a pnpmfile', ['packages/a/.pnpmfile.cjs'], WORKSPACE_SETTINGS, true],
    ['an untracked lock', [], WORKSPACE_SETTINGS, false],
  ])('refuses %s', (_, files, settings, tracked) => {
    expect(settingsProblems(files, settings, tracked)).toHaveLength(1);
  });
});

const entry = (id: string) => `  '${id}':\n    resolution: {integrity: sha512-x==}\n`;
const document = (...ids: string[]) =>
  `\nlockfileVersion: '9.0'\n\npackages:\n\n${ids.map(entry).join('\n')}\nsnapshots:\n\n  z: {}\n`;

describe('lock file', () => {
  const lock = `---${document('pnpm@1.0.0', '@pnpm/exe.x@1.0.0')}---${document('@s/a@2.0.0')}`;

  it('lists the packages of both documents', () => {
    expect(lockEntries(lock).map(({ name, version }) => `${name} ${version}`)).toEqual([
      'pnpm 1.0.0',
      '@pnpm/exe.x 1.0.0',
      '@s/a 2.0.0',
    ]);
  });

  it('accepts only the package manager in its own document', () => {
    expect(managerProblems(lock, 'pnpm@1.0.0')).toEqual([]);
    expect(managerProblems(document('a@1.0.0'), 'pnpm@1.0.0')).toEqual([]);
    expect(managerProblems(lock, 'pnpm@1.0.1')).toHaveLength(2);
    expect(managerProblems(lock, 'pnpm@^1.0.0')).toHaveLength(1);
    const other = `---${document('left-pad@1.0.0')}---${document('a@1.0.0')}`;
    expect(managerProblems(other, 'pnpm@1.0.0')).toHaveLength(1);
  });
});

describe('registry answers', () => {
  const locked = [{ name: 'a', version: '1.0.0', integrity: 'sha512-x==' }];
  const answer = (body: object, status = 200) =>
    (async () => new Response(JSON.stringify(body), { status })) as typeof fetch;
  const dist = { integrity: 'sha512-x==' };

  it('judges a package that is not installed here', async () => {
    const scripts = { postinstall: 'node x.js' };
    const found = await registryPackages(locked, answer({ license: 'GPL-3.0', scripts, dist }));
    expect(licenceProblems(found, true)).toEqual(['licence not allowed: a@1.0.0 GPL-3.0']);
    expect(scriptProblems(found)).toEqual(['install script not in the policy: a@1.0.0']);
    const native = await registryPackages(locked, answer({ gypfile: true, dist }));
    expect(scriptProblems(native)).toHaveLength(1);
  });

  it.each([
    ['another tarball', answer({ dist: { integrity: 'sha512-y==' } })],
    ['no integrity', answer({})],
    ['an error', answer({ dist }, 404)],
  ])('fails on %s', async (_, request) => {
    await expect(registryPackages(locked, request)).rejects.toThrow();
  });

  it('fails on an entry the lock gives no integrity', async () => {
    const entries = [{ name: 'a', version: 'file:../a', integrity: undefined }];
    await expect(registryPackages(entries, answer({}))).rejects.toThrow();
  });
});

describe('install scripts', () => {
  const scripted = (
    name: string,
    scripts: Record<string, string>,
    gyp = false,
    manager = false,
  ) => ({
    name,
    version: '1.0.0',
    scripts,
    gyp,
    manager,
  });

  it.each(['preinstall', 'install', 'postinstall'])('refuses %s', (script) => {
    expect(scriptProblems([scripted('a', { [script]: 'x' })])).toHaveLength(1);
  });

  it('refuses native code and allows the reviewed packages and other scripts', () => {
    expect(scriptProblems([scripted('a', {}, true)])).toHaveLength(1);
    const allowed = [
      scripted('fsevents', { install: 'x' }, true),
      scripted('pnpm', { postinstall: 'x' }, false, true),
      scripted('a', { test: 'x', prepare: 'x' }),
    ];
    expect(scriptProblems(allowed)).toEqual([]);
  });

  it('excepts pnpm only as the package manager', () => {
    expect(scriptProblems([scripted('pnpm', { postinstall: 'x' })])).toHaveLength(1);
    const lock = `---${document('pnpm@1.0.0')}---${document('pnpm@1.0.0')}`;
    expect(lockEntries(lock).map(({ manager }) => manager)).toEqual([true, false]);
  });
});

describe('licences', () => {
  it.each([
    'MIT',
    'BSD-3-Clause',
    'CC0-1.0',
    'MIT OR GPL-3.0',
    'GPL-3.0 OR MIT',
    '(MIT AND ISC)',
    '(GPL-3.0 OR Apache-2.0) AND MIT',
  ])('allows %s', (license) => {
    expect(licenceProblems([licensed(license)], false)).toEqual([]);
  });

  it.each([
    'GPL-3.0',
    'MPL-2.0',
    'BSD-4-Clause',
    'MIT AND GPL-3.0',
    'Apache-2.0 WITH LLVM-exception',
    'SEE LICENSE IN LICENSE',
    '(MIT',
    'MIT OR',
    'MIT OR )',
    'MIT OR WITH',
    'MIT OR AND',
    'AND OR MIT',
    '() OR MIT',
    '',
    undefined,
    { type: 'MIT' },
  ])('refuses %s', (license) => {
    expect(licenceProblems([licensed(license)], true)).toHaveLength(1);
  });

  it('excepts the named build tools under their one licence, and only as tools', () => {
    const tool = licensed('MPL-2.0', 'lightningcss-linux-x64-gnu');
    expect(licenceProblems([tool], true)).toEqual([]);
    expect(licenceProblems([tool], false)).toHaveLength(1);
    expect(licenceProblems([licensed('GPL-3.0', 'lightningcss')], true)).toHaveLength(1);
    expect(licenceProblems([licensed('MPL-2.0', 'lightningcss-other')], true)).toHaveLength(1);
  });
});
