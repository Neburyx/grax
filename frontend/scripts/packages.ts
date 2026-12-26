import { createHash } from 'node:crypto';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

const REGISTRY = 'https://registry.npmjs.org';

export interface Package {
  name: string;
  version: string;
  license?: unknown;
  scripts?: Record<string, string> | undefined;
  /** It has native code for npm to build. */
  gyp?: boolean | undefined;
  /** Where it is installed, when it is. */
  folder?: string;
  /** The folder of the virtual store it is in. */
  entry?: string;
  /** Locked for the package manager itself, not for the project. */
  manager?: boolean;
}

export interface LockEntry {
  name: string;
  version: string;
  integrity: string | undefined;
  manager?: boolean;
}

/** Every package in the virtual store, read from its own folder. */
export function installedPackages(workspace: string): Package[] {
  const store = join(workspace, 'node_modules/.pnpm');
  const found: Package[] = [];
  const read = (folder: string, within: string): void => {
    for (const entry of readdirSync(folder, { withFileTypes: true })) {
      const path = join(folder, entry.name);
      // Links lead to packages that are read from their own entry.
      if (!entry.isDirectory()) continue;
      if (entry.name.startsWith('@')) read(path, within);
      else {
        const manifest = JSON.parse(readFileSync(join(path, 'package.json'), 'utf8')) as Package;
        const gyp = existsSync(join(path, 'binding.gyp'));
        found.push({ ...manifest, gyp, folder: path, entry: within });
      }
    }
  };
  for (const entry of readdirSync(store, { withFileTypes: true })) {
    if (entry.isDirectory() && entry.name !== 'node_modules') {
      read(join(store, entry.name, 'node_modules'), entry.name);
    }
  }
  return found;
}

/** A line of the `packages` or `snapshots` section as pnpm writes it: a key, or what is under one. */
const KEY = /^ {2}('?)((?:@[\w.-]+\/)?[\w.-]+@[^'\s:]+)\1:(?: \{\})?$/;
const UNDER =
  /^(?: {4}[a-zA-Z]+:(?: .*)?| {6}('?)[@\w./-]+\1(?::(?: .*)?)?| {6}- \S+| {8}optional: true)$/;
const TOP = /^(?:---|lockfileVersion: '9\.0'|settings:|importers:|packages:|snapshots:)$/;

interface LockDocument {
  packages: Map<string, string[]>;
  snapshots: Map<string, string[]>;
}

/** Reads every line of those two sections; one that is in no known form refuses the file. */
function lockDocuments(lock: string): LockDocument[] {
  return lock.split(/^---$/m).flatMap((document) => {
    const found: LockDocument = { packages: new Map(), snapshots: new Map() };
    let section = '';
    let under: string[] | undefined;
    let locks = false;
    for (const line of document.split('\n')) {
      if (line === '') continue;
      if (!line.startsWith(' ')) {
        if (!TOP.test(line)) throw new Error(`the lock file: unknown line: ${line}`);
        section = line;
        locks ||= line === 'packages:';
        under = undefined;
        continue;
      }
      if (section !== 'packages:' && section !== 'snapshots:') continue;
      const key = KEY.exec(line)?.[2];
      if (key !== undefined) {
        under = [];
        found[section === 'snapshots:' ? 'snapshots' : 'packages'].set(key, under);
      } else if (under && UNDER.test(line)) under.push(line.trim());
      else throw new Error(`the lock file: unknown line: ${line}`);
    }
    return locks ? [found] : [];
  });
}

const nameAndVersion = (id: string) => {
  const at = id.indexOf('@', 1);
  return { name: id.slice(0, at), version: id.slice(at + 1) };
};

/** The keys of the snapshots one snapshot depends on. */
function dependenciesOf(under: string[]): string[] {
  let section = '';
  return under.flatMap((line) => {
    if (line.endsWith(':')) section = line;
    else if (section === 'dependencies:' || section === 'optionalDependencies:') {
      const [name = '', version = ''] = line.replaceAll("'", '').split(': ');
      return [`${name}@${version}`];
    }
    return [];
  });
}

/**
 * What an application's manifest declares for run time, and all that this needs: the folders of
 * workspace packages, and the locked packages by name and version.
 */
export function runtimeClosure(workspace: string, app: string) {
  const manifest = (folder: string) =>
    JSON.parse(readFileSync(join(workspace, folder, 'package.json'), 'utf8')) as {
      name?: string;
      dependencies?: Record<string, string>;
    };
  const members = new Map(
    readdirSync(join(workspace, 'packages'))
      .filter((name) => existsSync(join(workspace, 'packages', name, 'package.json')))
      .map((name) => [manifest(`packages/${name}`).name, `packages/${name}`]),
  );
  const lock = readFileSync(join(workspace, 'pnpm-lock.yaml'), 'utf8');
  const snapshots = lockDocuments(lock).at(-1)?.snapshots ?? new Map<string, string[]>();
  const folders = new Set([app]);
  const wanted: string[] = [];
  // Both lists grow while they are walked.
  for (const folder of folders) {
    for (const [name, version] of Object.entries(manifest(folder).dependencies ?? {})) {
      const member = members.get(name);
      if (version.startsWith('workspace:') && member) folders.add(member);
      else wanted.push(`${name}@${version}`);
    }
  }
  const keys = new Set<string>();
  const packages = new Set<string>();
  for (const one of wanted) {
    // A manifest names a version; its snapshot may name the peers it was resolved with too.
    for (const key of snapshots.keys()) {
      if (keys.has(key) || (key !== one && !key.startsWith(`${one}(`))) continue;
      keys.add(key);
      packages.add(key.split('(', 1)[0] ?? '');
      wanted.push(...dependenciesOf(snapshots.get(key) ?? []));
    }
  }
  const ids = [...snapshots.keys()].map((key) => key.split('(', 1)[0]);
  const twice = [...packages].filter((one) => ids.indexOf(one) !== ids.lastIndexOf(one));
  folders.delete(app);
  return { folders: [...folders], packages, twice };
}

/** The packages of every document in a lock file, installed here or not. */
export function lockEntries(lock: string): LockEntry[] {
  const documents = lockDocuments(lock);
  return documents.flatMap((document, index) => {
    // pnpm writes its own document first, before the project's.
    const manager = documents.length > 1 && index === 0;
    return [...document.packages].map(([id, under]) => ({
      ...nameAndVersion(id),
      integrity: /^resolution: \{integrity: ([^,}]+)/.exec(under[0] ?? '')?.[1],
      manager,
    }));
  });
}

/** Whether what a package declares it runs on leaves this machine out. */
function leftOut(under: string[], machine: { platform: string; arch: string }): boolean {
  const excludes = (field: string, value: string) => {
    const listed = under
      .find((line) => line.startsWith(`${field}: [`))
      ?.slice(field.length + 3, -1)
      .split(', ')
      .map((each) => each.replaceAll("'", ''));
    if (!listed) return false;
    const named = listed.filter((each) => !each.startsWith('!'));
    return listed.includes(`!${value}`) || (named.length > 0 && !named.includes(value));
  };
  return (
    excludes('os', machine.platform) ||
    excludes('cpu', machine.arch) ||
    // A C library is named for Linux only, where the pinned machines have glibc.
    excludes('libc', machine.platform === 'linux' ? 'glibc' : 'none')
  );
}

/**
 * The folder pnpm gives a snapshot in its virtual store, within the length its settings record. A
 * key that is too long for it, or has capitals, is cut short and told apart by its hash.
 */
export function storeEntry(snapshot: string, maxLength: number): string {
  let name = snapshot.replace(/[\\/:*?"<>|#]/g, '+');
  if (name.includes('(')) name = name.replace(/\)$/, '').replace(/\)\(|\(|\)/g, '_');
  const kept = name === name.toLowerCase() || name.startsWith('file+');
  if (name.length <= maxLength && kept) return name;
  const hash = createHash('sha256').update(name).digest('hex').slice(0, 32);
  return `${name.slice(0, maxLength - 33)}_${hash}`;
}

/**
 * The project's lock against the disk: every snapshot of it is installed in its own folder, or is
 * skipped because it is for another machine, and nothing else is there. One package may have
 * several snapshots, one for each set of the packages it shares with its dependents.
 */
export function installProblems(
  lock: string,
  installed: Package[],
  skipped: string[],
  machine: { platform: string; arch: string },
  maxLength: number,
): string[] {
  const idOf = (snapshot: string) => snapshot.split('(', 1)[0] ?? '';
  const documents = lockDocuments(lock);
  // Each document, the manager's too: a snapshot has a package and a package a snapshot.
  const unmatched = documents.flatMap(({ packages, snapshots }) => {
    const resolved = new Set([...snapshots.keys()].map(idOf));
    return [
      ...[...packages.keys()].filter((id) => !resolved.has(id)).map((id) => `no snapshot: ${id}`),
      ...[...resolved].filter((id) => !packages.has(id)).map((id) => `not in packages: ${id}`),
    ];
  });
  const none: LockDocument = { packages: new Map(), snapshots: new Map() };
  const { packages, snapshots: under } = documents.at(-1) ?? none;
  const snapshots = [...under.keys()];
  const at = (snapshot: string) => `${storeEntry(snapshot, maxLength)}/${idOf(snapshot)}`;
  const here = new Set(installed.map(({ entry, name, version }) => `${entry}/${name}@${version}`));
  const locked = new Set(snapshots.map(at));
  const away = new Set(skipped);
  return [
    ...unmatched,
    ...snapshots
      .filter((key) => here.has(at(key)) === away.has(key))
      .map((key) => `${away.has(key) ? 'installed and skipped' : 'not installed'}: ${key}`),
    ...[...here].filter((one) => !locked.has(one)).map((one) => `not in the lock: ${one}`),
    ...skipped.filter((key) => !snapshots.includes(key)).map((key) => `not in the lock: ${key}`),
    ...skipped
      .filter((key) => snapshots.includes(key) && !leftOut(packages.get(idOf(key)) ?? [], machine))
      .map((key) => `skipped, though for this machine: ${key}`),
  ];
}

/** What the registry says of each locked package; the answer must be for the locked tarball. */
export function registryPackages(entries: LockEntry[], request = fetch): Promise<Package[]> {
  return Promise.all(
    entries.map(async ({ name, version, integrity, manager = false }) => {
      const url = `${REGISTRY}/${name}/${version}`;
      const answer = await request(url, { signal: AbortSignal.timeout(30_000) });
      if (!answer.ok) throw new Error(`the registry answered ${answer.status} for ${url}`);
      const manifest = (await answer.json()) as Package & {
        gypfile?: boolean;
        dist?: { integrity?: string };
      };
      if (!integrity || manifest.dist?.integrity !== integrity) {
        throw new Error(`${name}@${version}: the registry's integrity is not the lock's`);
      }
      const { license, scripts, gypfile } = manifest;
      return { name, version, license, scripts, gyp: gypfile, manager };
    }),
  );
}
