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
  const read = (folder: string): void => {
    for (const entry of readdirSync(folder, { withFileTypes: true })) {
      const path = join(folder, entry.name);
      // Links lead to packages that are read from their own entry.
      if (!entry.isDirectory()) continue;
      if (entry.name.startsWith('@')) read(path);
      else {
        const manifest = JSON.parse(readFileSync(join(path, 'package.json'), 'utf8')) as Package;
        found.push({ ...manifest, gyp: existsSync(join(path, 'binding.gyp')), folder: path });
      }
    }
  };
  for (const entry of readdirSync(store, { withFileTypes: true })) {
    if (entry.isDirectory() && entry.name !== 'node_modules') {
      read(join(store, entry.name, 'node_modules'));
    }
  }
  return found;
}

/** The packages of every document in a lock file, installed here or not. */
export function lockEntries(lock: string): LockEntry[] {
  const documents = lock.split(/^---$/m).filter((document) => document.includes('\npackages:\n'));
  return documents.flatMap((document, index) => {
    const section = (document.split('\npackages:\n')[1] ?? '').split('\nsnapshots:\n')[0] ?? '';
    // pnpm writes its own document first, before the project's.
    const manager = documents.length > 1 && index === 0;
    return [...section.matchAll(/^ {2}(\S.*):\n(?: {4}resolution: \{integrity: ([^,}]+))?/gm)].map(
      ([, key = '', integrity]) => {
        const id = key.replaceAll("'", '');
        const at = id.indexOf('@', 1);
        return { name: id.slice(0, at), version: id.slice(at + 1), integrity, manager };
      },
    );
  });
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
