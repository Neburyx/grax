import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { dirname, isAbsolute, join, relative, resolve } from 'node:path';
import type { Plugin, ResolvedConfig } from 'vite';
import { installedPackages, lockEntries, type Package, runtimeClosure } from './packages.ts';

export const NOTICES = 'THIRD-PARTY-NOTICES.txt';
export const RECORD = 'provenance.json';
/** One run of the build stage writes the same id beside both builds. */
export const BUILD_ID = 'build-id';
const HEADING = 'Third-party software in this build\n\n';
const NONE = 'None.\n';
/** The test page is built from its own files, not its tests, and from any package's sources. */
const HARNESS_SOURCES = /^(packages\/[^/]+\/src\/|test-page\/(?!test\/))/;
const HELPERS = /^virtual:(vite|rolldown)\//;
/** The style sheets Vite builds with no further package. */
const STYLE = /\.(css|pcss|postcss)($|\?)/;

export interface BuildRecord {
  /** Workspace paths of all that went into the build; other modules as `virtual:` names. */
  modules: string[];
  /** Emitted files with a known origin, relative to the output folder. */
  files: string[];
  /** Every file the build wrote to it. */
  emitted: string[];
}

export interface Shipped extends Package {
  /** The licence and notice files of the package. */
  texts: string[];
  /** One of them is a licence with something in it. */
  terms: boolean;
}

function shippedPackage(folder: string): Shipped {
  const manifest = JSON.parse(readFileSync(join(folder, 'package.json'), 'utf8')) as Package;
  const files = readdirSync(folder, { withFileTypes: true })
    .filter((entry) => entry.isFile() && /^(licen[cs]e|copying|notice)/i.test(entry.name))
    .map(({ name }) => ({ name, text: readFileSync(join(folder, name), 'utf8').trim() }))
    .sort((a, b) => a.name.localeCompare(b.name));
  const terms = files.some(({ name, text }) => text !== '' && !/^notice/i.test(name));
  return { ...manifest, texts: files.map(({ text }) => text), terms };
}

/**
 * The third-party packages behind the modules, and the modules that are allowed from nowhere. An
 * application, which is shipped, holds only its own sources and what its manifest declares.
 */
export function shippedPackages(workspace: string, modules: string[], app?: string) {
  const id = ({ name, version }: { name: string; version: string }) => `${name}@${version}`;
  const lock = readFileSync(join(workspace, 'pnpm-lock.yaml'), 'utf8');
  // pnpm's own entries lock the package manager, not anything the project ships.
  const locked = new Set(
    lockEntries(lock)
      .filter((entry) => !entry.manager)
      .map(id),
  );
  const known = installedPackages(workspace).filter((found) => locked.has(id(found)));
  const closure = app === undefined ? undefined : runtimeClosure(workspace, app);
  const own = (path: string) =>
    closure === undefined
      ? HARNESS_SOURCES.test(path)
      : path === `${app}/index.html` ||
        [app, ...closure.folders].some((folder) => path.startsWith(`${folder}/src/`));
  const folders = new Set<string>();
  // A name and a version say which package ships only where the lock resolves them once.
  const refused = (closure?.twice ?? []).map((one) => `two peer resolutions in the lock: ${one}`);
  for (const module of modules) {
    const helper = HELPERS.exec(module)?.[1];
    const folder = /^(.*node_modules\/(@[^/]+\/)?[^/]+)\//.exec(module)?.[1];
    if (folder) {
      // pnpm links packages: the real folder says which one this is, not its name.
      const real = realpathSync(join(workspace, folder));
      const found = known.find((one) => one.folder === real);
      if (!found) refused.push(`not a locked, installed package: ${module}`);
      else if (closure && !closure.packages.has(id(found))) {
        refused.push(`not a dependency of the application: ${module}`);
      } else folders.add(real);
    } else if (helper) {
      const [only, other] = known.filter(({ name }) => name === helper);
      if (only?.folder && !other) folders.add(only.folder);
      else refused.push(`${module}: not one installed ${helper}`);
    } else if (!own(module)) refused.push(`not a source of this build: ${module}`);
  }
  return { packages: [...folders].sort().map(shippedPackage), refused };
}

const header = ({ name, version, license }: Package) => `--- ${name}@${version} (${license})`;

const section = (used: Shipped) => `${[header(used), ...used.texts].join('\n\n')}\n`;

export function notices(packages: Shipped[]): string {
  return HEADING + (packages.length > 0 ? packages.map(section).join('\n') : NONE);
}

export function noticeProblems(text: string, packages: Shipped[]): string[] {
  const id = ({ name, version }: Package) => `${name}@${version}`;
  const problems = packages
    .filter((used) => !used.terms)
    .map((used) => `no licence terms in ${id(used)}`);
  if (text !== notices(packages)) {
    const missing = packages.filter((used) => !text.includes(section(used)));
    problems.push(...missing.map((used) => `no notice for ${id(used)}`));
    problems.push('the notices are not those of the shipped packages');
  }
  return problems;
}

export function recordProblems(
  workspace: string,
  record: Pick<BuildRecord, 'modules' | 'files'>,
  emitted: string[],
  app?: string,
) {
  const unrecorded = emitted
    .filter((path) => path !== 'index.html' && path !== NOTICES && !record.files.includes(path))
    .map((path) => `emitted file that no build recorded: ${path}`);
  if (record.modules.length === 0) unrecorded.push('the build recorded no modules');
  return [...shippedPackages(workspace, record.modules, app).refused, ...unrecorded];
}

/** Records what goes into the main and worker builds, and writes the notices. */
export function provenance(
  workspace: string,
  app?: string,
): { main: Plugin; worker: () => Plugin[] } {
  const modules = new Set<string>();
  const files = new Set<string>();
  let root = workspace;
  let output = '';
  let resolved: ResolvedConfig;

  const add = (id: string) => {
    const path = id.replace(/^\0+/, '').split('?')[0] ?? '';
    modules.add(isAbsolute(path) ? relative(workspace, path) : `virtual:${path}`);
  };

  const plugin = (main: boolean): Plugin => ({
    name: 'provenance',
    configResolved(config) {
      resolved = config;
      if (!main) return;
      root = config.root;
      output = resolve(root, config.build.outDir);
    },
    buildStart() {
      // Whatever this build leaves is not what the id was written for. A development server
      // starts a build too, and replaces nothing.
      if (main && resolved.command === 'build') {
        rmSync(join(dirname(output), BUILD_ID), { force: true });
      }
    },
    generateBundle: {
      order: 'post',
      async handler(_, bundle) {
        // Style sheets are inlined into each other without becoming modules; Vite names them.
        // Loaded here: the gate starts before an install.
        const { preprocessCSS } = await import('vite');
        const sheets = new Set<string>();
        for (const id of this.getModuleIds()) {
          const file = id.split('?')[0] ?? '';
          if (!STYLE.test(id)) continue;
          if (STYLE.test(file)) sheets.add(file);
          else modules.add(`virtual:inline style in ${file}`);
        }
        for (const file of sheets) {
          if (!STYLE.test(file) || !existsSync(file)) continue;
          const { deps } = await preprocessCSS(readFileSync(file, 'utf8'), file, resolved);
          for (const dependency of deps ?? []) sheets.add(dependency);
        }
        for (const id of [...this.getModuleIds(), ...sheets]) add(id);
        const emitted = Object.values(bundle);
        const styled = new Set(
          emitted.flatMap((file) =>
            file.type === 'chunk' ? [...(file.viteMetadata?.importedCss ?? [])] : [],
          ),
        );
        for (const file of emitted) {
          if (file.type === 'chunk') {
            files.add(file.fileName);
            Object.keys(file.modules).forEach(add);
          } else {
            for (const source of file.originalFileNames) add(resolve(root, source));
            if (file.originalFileNames.length > 0 || styled.has(file.fileName)) {
              files.add(file.fileName);
            }
          }
        }
        if (!main) return;
        const { packages } = shippedPackages(workspace, [...modules], app);
        this.emitFile({ type: 'asset', fileName: NOTICES, source: notices(packages) });
      },
    },
    writeBundle(_, bundle) {
      if (!main) return;
      const record: BuildRecord = {
        modules: [...modules].sort(),
        files: [...files].sort(),
        emitted: Object.keys(bundle).sort(),
      };
      mkdirSync(dirname(output), { recursive: true });
      writeFileSync(join(dirname(output), RECORD), JSON.stringify(record, null, 2));
    },
  });

  return { main: plugin(true), worker: () => [plugin(false)] };
}
