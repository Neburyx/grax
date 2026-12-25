import { describe, expect, it } from 'vitest';
import { installProblems, lockEntries, registryPackages, storeEntry } from '../packages.ts';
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
    ['the old text', [], WORKSPACE_SETTINGS.replace('  - apps/*\n', ''), true],
    ['an .npmrc', ['.npmrc'], WORKSPACE_SETTINGS, true],
    ['a pnpmfile', ['packages/a/.pnpmfile.cjs'], WORKSPACE_SETTINGS, true],
    ['an untracked lock', [], WORKSPACE_SETTINGS, false],
    ['a native build file', ['packages/wire/binding.gyp'], WORKSPACE_SETTINGS, true],
  ])('refuses %s', (_, files, settings, tracked) => {
    expect(settingsProblems(files, settings, tracked)).toHaveLength(1);
  });
});

const entry = (id: string) => `  '${id}':\n    resolution: {integrity: sha512-x==}\n`;
const document = (...ids: string[]) =>
  `\nlockfileVersion: '9.0'\n\npackages:\n\n${ids.map(entry).join('\n')}\nsnapshots:\n\n${ids.map((id) => `  '${id}': {}`).join('\n')}\n`;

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

describe('the lock against the disk', () => {
  const mac = { platform: 'darwin', arch: 'arm64' };
  const lock = `
lockfileVersion: '9.0'

packages:

  a@1.0.0:
    resolution: {integrity: sha512-x==}
    peerDependencies:
      b: ^1 || ^2
    peerDependenciesMeta:
      b:
        optional: true

  b@1.0.0:
    resolution: {integrity: sha512-x==}
    os: [linux]

  c@1.0.0:
    resolution: {integrity: sha512-x==}
    cpu: ['!arm64']

snapshots:

  a@1.0.0(b@1.0.0):
    dependencies:
      b: 1.0.0
    transitivePeerDependencies:
      - b

  b@1.0.0:
    optional: true

  c@1.0.0: {}
`;
  /** A snapshot as it is found in the store. */
  const installedAs = (snapshot: string) => {
    const [id = ''] = snapshot.split('(');
    const [name = '', version = ''] = id.split('@');
    return { name, version, entry: storeEntry(snapshot, 120) };
  };
  const check = (installed: string[], skipped: string[], text = lock) =>
    installProblems(text, installed.map(installedAs), skipped, mac, 120);
  const a = 'a@1.0.0(b@1.0.0)';

  it('accepts what is installed and what is skipped for another machine', () => {
    expect(check([a], ['b@1.0.0', 'c@1.0.0'])).toEqual([]);
  });

  it.each<[string, string[], string[]]>([
    ['the same count of other packages', ['d@1.0.0'], ['b@1.0.0', 'c@1.0.0']],
    ['a locked package in neither', [], ['b@1.0.0', 'c@1.0.0']],
    ['a package in both', [a, 'b@1.0.0'], ['b@1.0.0', 'c@1.0.0']],
    ['a skipped package for this machine', [], [a, 'b@1.0.0', 'c@1.0.0']],
    ['the package installed beside other ones', ['a@1.0.0(b@9.0.0)'], ['b@1.0.0', 'c@1.0.0']],
  ])('refuses %s', (_, installed, skipped) => {
    expect(check(installed, skipped)).not.toEqual([]);
  });

  it.each([
    [
      'a package in another form',
      '  a@1.0.0:\n',
      '  a@1.0.0: {resolution: {integrity: sha512-x==}}\n',
    ],
    ['a quoted section', 'snapshots:', '"snapshots":'],
    ['another section', 'snapshots:', 'overrides:'],
    ['an empty flow map', 'packages:\n', 'packages: {}\n'],
    ['a line indented otherwise', '    os: [linux]', '   os: [linux]'],
    ['windows line ends', '    os: [linux]', '    os: [linux]\r'],
  ])('refuses %s', (_, written, other) => {
    expect(() => lockEntries(lock.replace(written, other))).toThrow('unknown line');
  });

  it('refuses a snapshot without its package, and the other way round', () => {
    expect(check([a], ['b@1.0.0'], lock.replace('  c@1.0.0: {}\n', ''))).toEqual([
      'no snapshot: c@1.0.0',
    ]);
  });

  it('asks for every snapshot of a package, not only for one of them', () => {
    const keys = ['a@1.0.0(b@1.0.0)', 'a@1.0.0(b@2.0.0)', 'b@1.0.0', 'b@2.0.0'];
    const [one, two] = keys as [string, string];
    const of = (key: string) => `  ${key}:\n    resolution: {integrity: sha512-x==}\n`;
    const twice = [
      `lockfileVersion: '9.0'\n\npackages:\n\n`,
      ['a@1.0.0', 'b@1.0.0', 'b@2.0.0'].map(of).join('\n'),
      `\nsnapshots:\n\n`,
      keys.map((key) => `  ${key}: {}\n`).join('\n'),
    ].join('');
    expect(check(keys, [], twice)).toEqual([]);
    const without = keys.filter((key) => key !== two);
    expect(check(without, [], twice)).toEqual([`not installed: ${two}`]);
    expect(check(without, [two], twice)).toEqual([`skipped, though for this machine: ${two}`]);
    expect(check(keys, [one], twice)).toEqual([
      `installed and skipped: ${one}`,
      `skipped, though for this machine: ${one}`,
    ]);
  });

  // The names are the ones that the pinned pnpm gave such snapshots.
  it.each<[string, string]>([
    [
      '@vitest/mocker@5.1.2(vite@8.4.5(@types/node@24.19.5))',
      '@vitest+mocker@5.1.2_vite@8.4.5_@types+node@24.19.5_',
    ],
    ['b@file:Up.tgz', 'b@file+Up.tgz_d595e00224baf32d02e6dc83f4f68108'],
    [`${'a'.repeat(130)}@file:long.tgz`, `${'a'.repeat(87)}_e50e791058cc95d6a43ca4a3c9ebc799`],
  ])('finds %s in the store', (snapshot, entry) => {
    expect(storeEntry(snapshot, 120)).toBe(entry);
  });
});

describe('workspace edges', () => {
  const of = (name: string, dependencies: Record<string, string>) => ({
    path: `packages/${name}/package.json`,
    json: { name: `@grax/${name}`, dependencies },
  });

  it('accepts the client on the wire and nothing else', () => {
    const client = of('client', { '@grax/wire': 'workspace:*' });
    expect(manifestProblems([of('wire', {}), client])).toEqual([]);
  });

  it.each([
    ['wire', { '@grax/client': 'workspace:*' }],
    ['wire', { a: '1.0.0' }],
    ['client', { a: '1.0.0' }],
    ['client', { '@grax/client': 'workspace:*' }],
    ['other', { '@grax/wire': 'workspace:*' }],
  ])('refuses a dependency of %s: %j', (name, dependencies) => {
    const all = [of('wire', {}), of('client', {}), of(name, dependencies)];
    expect(manifestProblems(all)).toEqual([expect.stringContaining('may not depend on')]);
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

  it.each(['axe-core', '@axe-core/playwright'])('excepts %s as a tool, never shipped', (name) => {
    expect(licenceProblems([licensed('MPL-2.0', name)], true)).toEqual([]);
    expect(licenceProblems([licensed('MPL-2.0', name)], false)).toEqual([
      `licence not allowed: ${name}@1.0.0 MPL-2.0`,
    ]);
  });
});

describe('the edges of applications', () => {
  const app = (path: string, dependencies: Record<string, string>) => ({
    path: `${path}/package.json`,
    json: { name: '@grax/browser', dependencies },
  });
  const own = ['client', 'language', 'wire'].map((name) => ({
    path: `packages/${name}/package.json`,
    json: { name: `@grax/${name}` },
  }));
  const refused = (path: string, dependencies: Record<string, string>) =>
    manifestProblems([...own, app(path, dependencies)]);

  it('accepts what the application and the language package are built on', () => {
    const local = { '@grax/client': 'workspace:*', '@grax/language': 'workspace:*' };
    expect(refused('apps/browser', { ...local, react: '19.3.1' })).toEqual([]);
    const editor = { '@codemirror/view': '6.44.4', '@codemirror/autocomplete': '6.20.4' };
    expect(refused('packages/language', editor)).toEqual([]);
  });

  it.each([
    ['packages/client', { '@grax/language': 'workspace:*' }],
    ['packages/language', { react: '19.3.1' }],
    ['packages/language', { '@grax/client': 'workspace:*' }],
    ['apps/browser', { vite: '8.4.5' }],
    ['apps/browser', { '@codemirror/autocomplete': '6.20.4' }],
    ['apps/browser', { '@grax/browser': 'workspace:*' }],
    ['apps/other', { react: '19.3.1' }],
    ['tools/x', { react: '19.3.1' }],
  ])('refuses in %s: %j', (path, dependencies) => {
    expect(refused(path, dependencies)).toEqual([expect.stringContaining('may not depend on')]);
  });

  it('asks exact versions there too', () => {
    expect(refused('apps/browser', { react: '^19.3.1' })).toHaveLength(1);
  });
});
