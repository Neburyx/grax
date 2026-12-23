import { spawnSync } from 'node:child_process';
import { existsSync, lstatSync, readdirSync, realpathSync } from 'node:fs';
import { basename, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

export const WORKSPACE = resolve(fileURLToPath(new URL('..', import.meta.url)));
export const REPOSITORY = resolve(WORKSPACE, '..');

/** Runs a command in the workspace and returns everything it printed; a failure throws it. */
export function run(command: string, args: string[], timeout = 600_000): string {
  const done = spawnSync(command, args, {
    cwd: WORKSPACE,
    encoding: 'utf8',
    maxBuffer: 1 << 27,
    timeout,
  });
  const output = `${done.stdout ?? ''}${done.stderr ?? ''}`;
  if (done.status !== 0) {
    throw new Error(
      `${basename(command)} ${args[0]} failed\n${done.error?.message ?? ''}${output}`,
    );
  }
  return output;
}

export function tool(name: string, args: string[]): string {
  return run(join(WORKSPACE, 'node_modules/.bin', name), args);
}

function gitPaths(args: string[]): string[] {
  const done = spawnSync('git', args, { cwd: REPOSITORY, encoding: 'utf8', maxBuffer: 1 << 27 });
  if (done.status !== 0) throw new Error(`git ${args.join(' ')} failed\n${done.stderr}`);
  return done.stdout.split('\0').filter(Boolean);
}

/** Tracked and untracked, not ignored files of the workspace, relative to it. */
export function workspaceFiles(): string[] {
  return gitPaths(['ls-files', '-z', '-co', '--exclude-standard', '--', 'frontend'])
    .map((path) => path.slice('frontend/'.length))
    .filter((path) => existsSync(join(WORKSPACE, path)));
}

/** The commit that is checked out. */
export function head(): string {
  return gitPaths(['rev-parse', 'HEAD'])[0]?.trim() ?? '';
}

/** Changed, staged and untracked files that the server is built from. */
export function uncommittedServerFiles(): string[] {
  const of = ['crates', 'Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml', '.cargo'];
  return gitPaths(['status', '--porcelain', '-z', '-uall', '--', ...of]);
}

export function changesOutsideWorkspace(): string[] {
  return gitPaths(['status', '--porcelain', '-z', '-uall', '--', '.', ':!frontend']);
}

export function trackedFiles(): string[] {
  return gitPaths(['ls-files', '-z']);
}

/** Ignored files under the workspace other than installed packages. */
export function strayIgnoredFiles(): string[] {
  const args = [
    'ls-files',
    '-z',
    '-o',
    '-i',
    '--exclude-standard',
    '--directory',
    '--',
    'frontend',
  ];
  return gitPaths(args).filter((path) => !/(^|\/)node_modules\/$/.test(path));
}

/**
 * Size and modification time of every file in the repository and in the linked build folder,
 * except where output is allowed: installed packages and `target/frontend/`.
 */
export function inventory(): Map<string, string> {
  const files = new Map<string, string>();
  const walk = (folder: string, shown: string): void => {
    for (const entry of readdirSync(folder, { withFileTypes: true })) {
      const path = `${shown}${entry.name}`;
      if (entry.name === '.git' || path === 'target' || path === 'target/frontend') continue;
      if (entry.name === 'node_modules' && path.startsWith('frontend/')) continue;
      const full = join(folder, entry.name);
      if (entry.isDirectory()) {
        walk(full, `${path}/`);
      } else {
        const stat = lstatSync(full, { bigint: true });
        files.set(path, `${stat.size}:${stat.mtimeNs}`);
      }
    }
  };
  walk(REPOSITORY, '');
  const target = join(REPOSITORY, 'target');
  if (existsSync(target)) walk(realpathSync(target), 'target/');
  return files;
}
