import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { createSplitter } from '../../../packages/client/src/lines.ts';
// Here and not beside the client's tests: no test of a package may import from another's folder.
import { corpusFiles, ROOT } from '../../../packages/wire/test/fixtures/corpus.ts';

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

/** The lines of a file, found without the splitter. */
function expected(bytes: Uint8Array) {
  const found: string[] = [];
  let from = 0;
  for (const [at, byte] of bytes.entries()) {
    if (byte !== 10) continue;
    found.push(`true ${bytes.slice(from, at).join()}`);
    from = at + 1;
  }
  if (from < bytes.length) found.push(`false ${bytes.slice(from).join()}`);
  return found;
}

it('splits every JSON and NDJSON fixture of the server the same, wherever it is cut', () => {
  const files = corpusFiles().filter((path) => /\.(nd)?json$/.test(path));
  // The single documents and the streams; a fixture that is not found must not pass unnoticed.
  expect(files).toHaveLength(137);
  expect(files.filter((path) => path.endsWith('.ndjson'))).toHaveLength(8);
  for (const file of files) {
    const bytes = readFileSync(join(ROOT, file));
    const whole = expected(bytes);
    expect(lines([bytes]), file).toEqual(whole);
    for (let at = 0; at <= bytes.length; at++) {
      expect(lines([bytes.subarray(0, at), bytes.subarray(at)]), file).toEqual(whole);
    }
    expect(lines(Array.from(bytes, (byte) => Uint8Array.of(byte))), file).toEqual(whole);
  }
});
