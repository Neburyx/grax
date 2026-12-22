import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { decodeTerminal, ERROR_CODES, TERMINAL_REASONS } from '../../src/index.ts';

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
      expect(decodeTerminal(JSON.stringify({ format_version: 2, body })).body).toEqual(body);
    }
  });

  it('has every terminal reason of the server, and no other', () => {
    const reasons = variants('grax-wire/src/dto.rs', 'WireTerminalReason', 'snake_case');
    expect([...TERMINAL_REASONS]).toEqual(reasons.map(snake));
  });
});
