import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, it } from 'vitest';
import { createSplitter } from '../../src/lines.ts';

const ROOT = fileURLToPath(
  new URL('../../../../../crates/grax-wire/fixtures/v2/', import.meta.url),
);

function lines(pieces: Uint8Array[]) {
  const splitter = createSplitter(() => Number.MAX_SAFE_INTEGER);
  const found: string[] = [];
  const take = (bytes: Uint8Array, ended: boolean) => found.push(`${ended} ${bytes.join()}`);
  for (const piece of pieces) {
    for (const line of splitter.push(piece)) take(line.bytes, line.ended);
  }
  const last = splitter.end();
  if (last) take(last.bytes, last.ended);
  return found;
}

it('splits every JSON and NDJSON fixture of the server the same, wherever it is cut', () => {
  const files = readdirSync(ROOT, { recursive: true, encoding: 'utf8' }).filter(
    (path) => /\.(nd)?json$/.test(path) && path !== 'manifest.json',
  );
  // The single documents and the streams; a fixture that is not found must not pass unnoticed.
  expect(files).toHaveLength(134);
  expect(files.filter((path) => path.endsWith('.ndjson'))).toHaveLength(8);
  for (const file of files) {
    const bytes = readFileSync(join(ROOT, file));
    const whole = lines([bytes]);
    for (let at = 0; at <= bytes.length; at++) {
      expect(lines([bytes.subarray(0, at), bytes.subarray(at)]), file).toEqual(whole);
    }
    expect(lines(Array.from(bytes, (byte) => Uint8Array.of(byte))), file).toEqual(whole);
  }
});
