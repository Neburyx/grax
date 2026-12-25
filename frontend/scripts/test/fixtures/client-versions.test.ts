import { afterEach, expect, it, vi } from 'vitest';
// Here and not beside the client's tests: the corpus is read by the guarded reader of the decoders'
// own fixture tests, and no test of a package may import from another package's folder.
import { execute } from '../../../packages/client/src/execute.ts';
import type { FromWorker } from '../../../packages/client/src/protocol.ts';
import { manifest, textOf } from '../../../packages/wire/test/fixtures/corpus.ts';

/** The server's JSON documents of another version, whatever each one is a document of. */
const others = manifest().filter(
  ({ id, encoding }) => encoding !== 'protobuf' && id.startsWith('control.unsupported_version_'),
);

afterEach(() => vi.unstubAllGlobals());

it('finds every document of another version', () => {
  expect(others).toHaveLength(16);
});

// The id as its own argument: `$id` cuts a long one short, and two cases then share a name.
it.each(others.map((entry) => [entry.id, entry] as const))(
  'ends a run answered with %s as a mismatch',
  async (_, { path }) => {
    // The server ends every line of a stream; a fixture of one record is its line without the end.
    const body = /ndjson_/.test(path) ? `${textOf(path)}\n` : textOf(path);
    vi.stubGlobal('fetch', async () => new Response(body));
    const posted: FromWorker[] = [];
    const start = {
      type: 'start',
      runId: 1,
      queryHandle: 'ABEiM0RVZneImaq7zN3u_w',
      body: '',
    } as const;
    await execute(start, new AbortController().signal, (message) => posted.push(message));
    expect(posted).toEqual([
      { type: 'response', runId: 1, status: 200 },
      { type: 'end', runId: 1, end: { kind: 'version-mismatch', source: 'answer', status: 200 } },
      { type: 'released', runId: 1 },
    ]);
  },
);
