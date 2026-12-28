import { lockEntries, type Package } from './packages.ts';

const LICENCES = new Set([
  'MIT',
  'ISC',
  'BSD-2-Clause',
  'BSD-3-Clause',
  'Apache-2.0',
  '0BSD',
  'CC0-1.0',
]);

/** Build and test tools allowed under MPL-2.0. Nothing here may be shipped. */
const MPL_TOOLS = new Set(
  [
    '',
    '-android-arm64',
    '-darwin-arm64',
    '-darwin-x64',
    '-freebsd-x64',
    '-linux-arm-gnueabihf',
    '-linux-arm64-gnu',
    '-linux-arm64-musl',
    '-linux-x64-gnu',
    '-linux-x64-musl',
    '-win32-arm64-msvc',
    '-win32-x64-msvc',
  ]
    .map((platform) => `lightningcss${platform}`)
    // The accessibility check of the browser tests.
    .concat('@axe-core/playwright', 'axe-core'),
);

/** The whole of `pnpm-workspace.yaml`: any new setting is reviewed here. */
export const WORKSPACE_SETTINGS = `packages:
  - packages/*
  - apps/*
engineStrict: true
verifyDepsBeforeRun: false
allowBuilds:
  fsevents: false
`;

const EXACT = /^\d+\.\d+\.\d+(-[\w.-]+)?(\+[\w.-]+)?$/;
const KINDS = ['dependencies', 'devDependencies', 'optionalDependencies', 'peerDependencies'];

/**
 * What each package of the workspace may depend on, imported or not; a manifest that is not listed,
 * the root's aside, may depend on nothing.
 */
export const EDGES: Record<string, string[]> = {
  'packages/wire/package.json': [],
  'packages/client/package.json': ['@grax/wire'],
  'packages/graph-view/package.json': [
    '@grax/wire',
    'sigma',
    'graphology',
    'graphology-types',
    'graphology-layout-forceatlas2',
  ],
  'packages/language/package.json': [
    '@codemirror/autocomplete',
    '@codemirror/state',
    '@codemirror/view',
  ],
  'apps/browser/package.json': [
    '@grax/client',
    '@grax/graph-view',
    '@grax/language',
    '@grax/wire',
    'react',
    'react-dom',
    '@codemirror/state',
    '@codemirror/view',
    '@codemirror/commands',
    '@types/react',
    '@types/react-dom',
  ],
};

export interface Manifest {
  path: string;
  json: Record<string, unknown>;
}

export function manifestProblems(manifests: Manifest[]): string[] {
  const own = new Set(manifests.map(({ json }) => json.name));
  return manifests.flatMap(({ path, json }) => {
    const problems = ['pnpm', 'resolutions']
      .filter((key) => key in json)
      .map((key) => `${path}: the ${key} key is not allowed`);
    // An install also runs these for the workspace's own packages.
    for (const script of Object.keys(json.scripts ?? {})) {
      if (/^(pre|post)?(install|prepare)$/.test(script)) problems.push(`${path}: ${script} script`);
    }
    for (const kind of KINDS) {
      for (const [name, range] of Object.entries((json[kind] ?? {}) as Record<string, string>)) {
        if (path !== 'package.json' && !EDGES[path]?.includes(name)) {
          problems.push(`${path}: may not depend on ${name}`);
        }
        if (EXACT.test(range) || (range === 'workspace:*' && own.has(name))) continue;
        problems.push(`${path}: ${name} is not an exact version: ${range}`);
      }
    }
    return problems;
  });
}

export function settingsProblems(
  files: string[],
  settings: string,
  lockTracked: boolean,
): string[] {
  const problems = files
    .filter((path) => /(^|\/)(\.npmrc|\.pnpmfile\.[cm]?js|binding\.gyp)$/.test(path))
    .map((path) => `install settings or native build file: ${path}`);
  if (settings !== WORKSPACE_SETTINGS) {
    problems.push('pnpm-workspace.yaml is not the reviewed text');
  }
  if (!lockTracked) problems.push('the lock file is not tracked');
  return problems;
}

/** The lock file's first document, when there are two, locks the package manager and nothing else. */
export function managerProblems(lock: string, packageManager: unknown): string[] {
  const version = /^pnpm@(.+)$/.exec(String(packageManager))?.[1];
  if (!version || !EXACT.test(version)) return [`packageManager is not exact: ${packageManager}`];
  return lockEntries(lock)
    .filter((entry) => entry.manager)
    .filter((entry) => !/^(pnpm$|@pnpm\/)/.test(entry.name) || entry.version !== version)
    .map((entry) => `not the package manager: ${entry.name}@${entry.version}`);
}

/**
 * `fsevents` declares a script that is never run. The package manager's own `pnpm` declares some
 * that these project settings do not govern.
 */
export function scriptProblems(packages: Package[]): string[] {
  return packages
    .filter(({ name, manager }) => !(name === 'fsevents' || (name === 'pnpm' && manager)))
    .filter(
      ({ scripts, gyp }) =>
        gyp || ['preinstall', 'install', 'postinstall'].some((key) => scripts?.[key]),
    )
    .map(({ name, version }) => `install script not in the policy: ${name}@${version}`);
}

/** SPDX `OR` needs one side allowed, `AND` both. Anything that cannot be read is refused. */
function expressionAllowed(expression: string): boolean {
  const tokens: string[] = expression.match(/\(|\)|[^\s()]+/g) ?? [];
  let at = 0;
  let readable = true;
  const atom = (): boolean => {
    const token = tokens[at++];
    if (token === '(') {
      const inner = either();
      readable &&= tokens[at++] === ')';
      return inner;
    }
    // An operator or a missing word is not a licence.
    readable &&= token !== undefined && !/^(\)|AND|OR|WITH)$/.test(token);
    return LICENCES.has(token ?? '');
  };
  const both = (): boolean => {
    let allowed = atom();
    while (tokens[at] === 'AND') {
      at++;
      allowed = atom() && allowed;
    }
    return allowed;
  };
  const either = (): boolean => {
    let allowed = both();
    while (tokens[at] === 'OR') {
      at++;
      allowed = both() || allowed;
    }
    return allowed;
  };
  const allowed = either();
  return allowed && readable && at === tokens.length;
}

/** `tools` admits the MPL-2.0 exception, which no shipped package gets. */
export function licenceProblems(packages: Package[], tools: boolean): string[] {
  return packages
    .filter(({ name, license }) => {
      if (tools && license === 'MPL-2.0' && MPL_TOOLS.has(name)) return false;
      return typeof license !== 'string' || !expressionAllowed(license);
    })
    .map(({ name, version, license }) => `licence not allowed: ${name}@${version} ${license}`);
}
