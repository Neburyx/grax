import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { INDEX_STATES, JOB_KINDS } from '../../src/admin.ts';
import {
  CONDITIONS_OBSERVED,
  MEMORY_PRESSURES,
  READINESS_REASONS,
  READINESS_STATES,
  SERVICE_STATES,
  STORAGE_HEALTH_STATES,
} from '../../src/health.ts';
import {
  decodeCapabilities,
  decodeTerminal,
  ERROR_CODES,
  TERMINAL_REASONS,
  WireError,
} from '../../src/index.ts';
import { JOB_STATES } from '../../src/response.ts';

// The closed lists are held to the server's sources, not only to the cases it happens to write.
const CRATES = new URL('../../../../../crates/', import.meta.url);
const source = (file: string) => readFileSync(join(fileURLToPath(CRATES), file), 'utf8');

/** The variants of an enum; anything in it but a plain variant or a comment fails. */
function variants(file: string, name: string, renaming: string): string[] {
  const text = source(file);
  const start = text.indexOf(`pub enum ${name} {\n`);
  expect(start).toBeGreaterThan(0);
  expect(text.slice(0, start).trimEnd()).toMatch(
    new RegExp(`#\\[serde\\(rename_all = "${renaming}"\\)\\]$`),
  );
  const lines = text.slice(start, text.indexOf('\n}', start)).split('\n').slice(1);
  return lines
    .map((line) => line.trim())
    .filter((line) => !line.startsWith('//'))
    .map((line) => {
      const [, variant] = /^([A-Z][A-Za-z]*),$/.exec(line) ?? [];
      if (!variant) throw new Error(`not a plain variant: ${line}`);
      return variant;
    });
}

const snake = (name: string) => name.replace(/(?<!^)(?=[A-Z])/g, '_').toLowerCase();

describe('closed lists', () => {
  const codes = variants('grax-wire/src/error.rs', 'WireErrorCode', 'SCREAMING_SNAKE_CASE');

  it('has every error code of the server, and no other', () => {
    expect([...ERROR_CODES]).toEqual(codes.map((name) => snake(name).toUpperCase()));
  });

  it('accepts for each code the public message of the server', () => {
    const text = source('grax-core/src/error.rs');
    const start = text.indexOf('pub const fn public_message');
    const arms = text.slice(start, text.indexOf('\n    }\n', start));
    const found = [...arms.matchAll(/ErrorCode::(\w+) => \{?\s*"([^"\\]*)"/g)];
    // Every arm is read: a wildcard or an arm of another shape would be left over.
    expect(found).toHaveLength(arms.split('=>').length - 1);
    expect(found.map(([, name]) => name).sort()).toEqual([...codes].sort());
    for (const [, name = '', message] of found) {
      const code = snake(name).toUpperCase();
      const body = { kind: 'error', code, message };
      expect(decodeTerminal(JSON.stringify({ format_version: 3, body })).body).toEqual(body);
    }
  });

  it('has every terminal reason of the server, and no other', () => {
    const reasons = variants('grax-wire/src/dto.rs', 'WireTerminalReason', 'snake_case');
    expect([...TERMINAL_REASONS]).toEqual(reasons.map(snake));
  });

  it.each([
    ['service state', 'WireServiceState', 'lowercase', SERVICE_STATES],
    ['storage health state', 'WireStorageHealthState', 'snake_case', STORAGE_HEALTH_STATES],
    ['memory pressure', 'WireMemoryPressure', 'snake_case', MEMORY_PRESSURES],
    ['readiness answer', 'WireReadiness', 'snake_case', READINESS_STATES],
    ['readiness reason', 'WireReadinessReason', 'snake_case', READINESS_REASONS],
    ['observed condition', 'WireConditionObserved', 'snake_case', CONDITIONS_OBSERVED],
    ['job kind', 'WireJobKind', 'lowercase', JOB_KINDS],
    ['index state', 'WireIndexState', 'lowercase', INDEX_STATES],
    ['job state', 'WireIndexJobState', 'snake_case', JOB_STATES],
  ])('has every %s of the server, and no other', (_, name, renaming, held) => {
    const rename = renaming === 'lowercase' ? (each: string) => each.toLowerCase() : snake;
    expect([...held]).toEqual(variants('grax-wire/src/dto.rs', name, renaming).map(rename));
  });
});

describe('capability bounds', () => {
  const text = source('grax-core/src/capability.rs');
  const bound = (name: string) => {
    const [, value] = new RegExp(`const MAX_CAPABILITY_${name}: usize = (\\d+);`).exec(text) ?? [];
    expect(value).toBeDefined();
    return Number(value);
  };
  type Entry = { id: string; metadata: { reserved: Record<string, string> } };
  const entry = (id: string, reserved: Record<string, string> = {}): Entry => ({
    id,
    metadata: { reserved },
  });
  const decode = (...entries: Entry[]) =>
    decodeCapabilities(JSON.stringify({ format_version: 3, entries }));
  const holds = (limit: number, built: (size: number) => Entry[]) => {
    expect(() => decode(...built(limit))).not.toThrow();
    expect(() => decode(...built(limit + 1))).toThrow(new WireError('invalid-metadata'));
  };

  it('holds the number of entries', () => {
    holds(bound('ENTRIES'), (size) =>
      Array.from({ length: size }, (_, at) => entry(`c${1000 + at}`)),
    );
  });

  it('holds the bytes of an id', () => {
    holds(bound('ID_BYTES'), (size) => [entry('i'.repeat(size))]);
  });

  it('holds the number of metadata entries', () => {
    holds(bound('METADATA_ENTRIES'), (size) => [
      entry('c', Object.fromEntries(Array.from({ length: size }, (_, at) => [`k${at}`, '']))),
    ]);
  });

  // Characters of one to four bytes, so that a count of characters or of UTF-16 units differs.
  const sized = (bytes: number, char: string) => {
    const width = new TextEncoder().encode(char).length;
    return char.repeat(Math.floor(bytes / width)) + 'x'.repeat(bytes % width);
  };

  it.each(['x', '\u00e9', '\u20ac', '\u{1f600}'])(
    'holds the bytes of a key and a value: %s',
    (char) => {
      holds(bound('METADATA_KEY_BYTES'), (size) => [entry('c', { [sized(size, char)]: '' })]);
      holds(bound('METADATA_VALUE_BYTES'), (size) => [entry('c', { k: sized(size, char) })]);
    },
  );
});
