import { readdirSync, readFileSync } from 'node:fs';
import { join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

/** The fixtures the server's own tests produce and check. */
export const ROOT = fileURLToPath(
  new URL('../../../../../crates/grax-wire/fixtures/v3/', import.meta.url),
);
const FAMILIES = 'admin cell control error health ndjson request response value'.split(' ');

export interface Entry {
  id: string;
  path: string;
  family: string;
  encoding: string;
}

/** Every file of the corpus but its manifest; a link or anything else that is not a folder throws. */
export function corpusFiles(root = ROOT): string[] {
  const entries = readdirSync(root, { recursive: true, withFileTypes: true });
  return entries.flatMap((entry) => {
    if (entry.isDirectory()) return [];
    const path = relative(root, join(entry.parentPath, entry.name));
    if (!entry.isFile()) throw new Error(`neither a file nor a folder: ${path}`);
    return path === 'manifest.json' ? [] : [path];
  });
}

export const manifest = () =>
  JSON.parse(readFileSync(join(ROOT, 'manifest.json'), 'utf8')) as Entry[];

const walked = new Set(corpusFiles());

/** Reads a file the walk found; a path is never taken from the manifest on trust. */
export function textOf(path: string): string {
  if (!walked.has(path)) throw new Error(`not a file of the corpus: ${path}`);
  const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
  return decoder.decode(readFileSync(join(ROOT, path)));
}

/** The producer's naming; its read streams are the only JSON files not ending in `.json`. */
function wellNamed({ id, path, family, encoding }: Entry): boolean {
  const twin = encoding === 'protobuf';
  const suffix = twin ? '.protobuf' : '';
  const name = id.slice(family.length + 1, id.length - suffix.length);
  const stream = family === 'control' && name.startsWith('stream_');
  const extension = twin ? 'pb' : stream ? 'ndjson' : 'json';
  return (
    FAMILIES.includes(family) &&
    (twin || encoding === 'json') &&
    /^[a-z0-9_]+$/.test(name) &&
    id === `${family}.${name}${suffix}` &&
    path === `${family}/${name}.${extension}`
  );
}

const repeated = (names: string[]) => names.filter((name, at) => names.indexOf(name) !== at);

/** The manifest must list exactly the files, and its JSON cases be exactly handled or pending. */
export function partitionProblems(
  entries: Entry[],
  files: string[],
  handled: string[],
  pending: string[],
): string[] {
  const ids = entries.map(({ id }) => id);
  const paths = entries.map(({ path }) => path);
  const cases = entries.filter(({ encoding }) => encoding !== 'protobuf').map(({ id }) => id);
  const claimed = [...handled, ...pending];
  const findings: [string, string[]][] = [
    ['duplicate id', repeated(ids)],
    ['duplicate path', repeated(paths)],
    ['claimed twice', repeated(claimed)],
    ['missing file', paths.filter((path) => !files.includes(path))],
    ['unlisted file', files.filter((path) => !paths.includes(path))],
    ['neither handled nor pending', cases.filter((id) => !claimed.includes(id))],
    ['not a case of the manifest', claimed.filter((id) => !cases.includes(id))],
    ['misnamed', entries.filter((entry) => !wellNamed(entry)).map(({ id }) => id)],
  ];
  return [
    ...(entries.length === 0 ? ['empty manifest'] : []),
    ...(handled.length === 0 ? ['nothing is handled'] : []),
    ...findings.flatMap(([what, names]) => names.map((name) => `${what}: ${name}`)),
  ];
}
