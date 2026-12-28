import { ERROR_CODES, type ErrorCode } from '@grax/wire';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  ADMIN_CHANGE_DEADLINE_MS,
  ADMIN_READ_DEADLINE_MS,
  createIndex,
  dropIndex,
  type IndexChange,
  listIndexes,
  MAX_INDEX_ANSWER,
  MAX_METRICS_ANSWER,
  MAX_SMALL_ANSWER,
  readHealth,
  readIndexJob,
  readMetricsText,
} from '../src/admin.ts';

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

/** The texts of `fixtures/v3/admin`, `health` and `response` of the wire crate. */
const LIST =
  '{"format_version":3,"indexes":[{"label":"Person","property":"name","index_id":0,"generation":0,"state":"online"}]}';
const JOB =
  '{"format_version":3,"job_id":0,"kind":"create","index_id":0,"generation":0,"label":"Person","property":"name","state":"online","progress":"3"}';
const HEALTH =
  '{"format_version":3,"state":"running","active_reads":1,"active_writes":0,"read_queue_depth":2,"reserved_bytes":4096,"scheduler_id":7,"config_fingerprint":3735928559,"capabilities":{"format_version":3,"entries":[]},"storage_engine":"rocksdb","schema_version":5,"build_version":"0.1.0","storage_health":{"state":"unknown"},"memory_pressure":"unknown","readiness":"not_ready","reasons":["storage_unknown","memory_pressure"],"generation":1,"holds":[]}';
const DDL =
  '{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"ddl","job_id":7,"index_id":0,"generation":0,"state":"building"}}';
const COMMITTED =
  '{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"committed"}}';
const METRICS = '# TYPE store_wal_bytes gauge\nstore_wal_bytes 12\n';

/** Each code of the server, its message, and what a change answered with it gives. */
const CODES: [ErrorCode, string, 'refused' | 'unknown' | 'version-mismatch'][] = [
  ['SYNTAX_ERROR', 'The statement is not valid.', 'refused'],
  ['UNSUPPORTED_STATEMENT', 'The statement uses an unsupported feature.', 'refused'],
  ['UNSUPPORTED_VERSION', 'The wire format version is not supported.', 'version-mismatch'],
  ['RESOURCE_LIMIT', 'The operation exceeded a configured resource limit.', 'unknown'],
  ['UNDEFINED_VARIABLE', 'The statement references an undefined variable.', 'refused'],
  ['UNKNOWN_FUNCTION', 'The statement references an unknown function.', 'refused'],
  ['INVALID_QUERY', 'The query is not valid for this operation.', 'refused'],
  ['UNKNOWN_PARAMETER', 'A required query parameter was not provided.', 'refused'],
  ['INVALID_ARGUMENT', 'The operation received an invalid argument.', 'refused'],
  ['TYPE_ERROR', 'The operation encountered an incompatible value type.', 'refused'],
  ['DDL_REQUIRES_AUTO_COMMIT', 'Index DDL requires auto-commit.', 'refused'],
  ['REQUEST_TOO_LARGE', 'The request exceeds the configured size limit.', 'refused'],
  ['WRITE_TOO_LARGE', 'The write exceeds the configured transaction limits.', 'refused'],
  ['ARITHMETIC_OVERFLOW', 'Checked arithmetic overflowed.', 'refused'],
  ['CAPACITY_ERROR', 'A persistent identifier or counter reached capacity.', 'unknown'],
  ['CANCELLED', 'The operation was cancelled before it took effect.', 'refused'],
  ['DEADLINE_EXCEEDED', 'The operation deadline expired before commit.', 'refused'],
  ['BUSY', 'The database is busy; try again later.', 'unknown'],
  ['DATABASE_BUSY', 'The database is already open by another owner.', 'unknown'],
  ['SCHEDULER_ALREADY_RUNNING', 'Index maintenance is already running.', 'unknown'],
  ['SCHEDULER_PANICKED', 'Index maintenance stopped unexpectedly.', 'unknown'],
  ['ALREADY_SERVING', 'A serving session is already active for this database.', 'unknown'],
  ['INVALID_CONFIGURATION', 'The database configuration is invalid.', 'unknown'],
  ['UNSUPPORTED_FILE', 'The database file layout is unsupported.', 'unknown'],
  ['MIGRATION_REQUIRED', 'The database requires an explicit migration.', 'unknown'],
  ['IO_ERROR', 'The storage operation failed.', 'unknown'],
  ['CODEC_ERROR', 'Stored data could not be encoded or decoded.', 'unknown'],
  ['CORRUPTION', 'The database contains invalid or corrupted data.', 'unknown'],
  ['NODE_NOT_FOUND', 'The requested node does not exist.', 'refused'],
  ['EDGE_NOT_FOUND', 'The requested edge does not exist.', 'refused'],
  ['MISSING_ENDPOINT', 'A relationship endpoint does not exist.', 'refused'],
  ['NODE_HAS_EDGES', 'The node still has relationships; use detach delete.', 'refused'],
  ['INDEX_ENCODING_ERROR', 'An indexed value cannot be encoded.', 'refused'],
  ['INDEX_ALREADY_EXISTS', 'The index already exists.', 'refused'],
  ['INDEX_NOT_FOUND', 'The requested index does not exist.', 'refused'],
  ['INDEX_JOB_NOT_FOUND', 'The requested index job does not exist.', 'unknown'],
  ['INTERNAL_ERROR', 'An internal error occurred.', 'unknown'],
  ['RESPONSE_BUFFER_OVERFLOW', 'The response exceeded the maximum buffered size.', 'unknown'],
  [
    'SCHEDULER_STOPPED',
    "The database's index scheduler has stopped; reopen the database to restart serving.",
    'unknown',
  ],
  [
    'STORAGE_UNAVAILABLE',
    'The store cannot accept writes. This request was not applied.',
    'refused',
  ],
  ['NOT_PERMITTED', 'This request is not permitted.', 'refused'],
  [
    'OUTCOME_UNKNOWN',
    'The outcome of the change is unknown. Check before repeating it.',
    'unknown',
  ],
];

/** An error document; `message` must be the code's own for it to be read. */
const error = (code: ErrorCode, version = 3) => {
  const message = CODES.find(([each]) => each === code)?.[1];
  return JSON.stringify({ format_version: version, code, message });
};

type Init = RequestInit & { signal: AbortSignal };
type Answering = (signal: AbortSignal) => Response | Promise<Response>;

function serve(answer: Answering) {
  const calls: [string, Init][] = [];
  vi.stubGlobal('fetch', async (url: string, init: Init) => {
    calls.push([url, init]);
    return answer(init.signal);
  });
  return calls;
}

const answers = (body: ConstructorParameters<typeof Response>[0], status = 200) =>
  serve(() => new Response(body, { status }));

const failure = (of: string) => ({ kind: 'failed', failure: of });

/** A request with no answer, which only its abort ends, as with native fetch. */
const unanswered = (signal: AbortSignal) =>
  new Promise<Response>((_, reject) => {
    signal.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
  });

/** Headers and part of a body, which only the abort ends. */
const stalled = (status: number) => (signal: AbortSignal) =>
  new Response(
    new ReadableStream({
      start(stream) {
        stream.enqueue(new TextEncoder().encode('{"format_version":3'));
        signal.addEventListener('abort', () =>
          stream.error(new DOMException('aborted', 'AbortError')),
        );
      },
    }),
    { status },
  );

const broken = () =>
  new Response(new ReadableStream({ start: (stream) => stream.error(new TypeError('broken')) }), {
    status: 202,
  });

/** `text`, padded with spaces to `bytes`, which JSON allows after a document. */
const sized = (text: string, bytes: number) => text + ' '.repeat(bytes - text.length);

const READS = [
  { name: 'the list', call: listIndexes, path: '/indexes', text: LIST, bound: MAX_INDEX_ANSWER },
  {
    name: 'a job',
    call: (signal?: AbortSignal) => readIndexJob(7, signal),
    path: '/index-jobs/7',
    text: JOB,
    bound: MAX_INDEX_ANSWER,
  },
  { name: 'health', call: readHealth, path: '/health', text: HEALTH, bound: MAX_SMALL_ANSWER },
  {
    name: 'the metrics',
    call: readMetricsText,
    path: '/metrics',
    text: METRICS,
    bound: MAX_METRICS_ANSWER,
  },
] as const;

const CHANGES = [
  { name: 'a create', call: createIndex, method: 'POST' },
  { name: 'a drop', call: dropIndex, method: 'DELETE' },
] as const;

describe('the bounds', () => {
  it('are 4 MiB, 64 KiB, 1 MiB, 10 s and 35 s', () => {
    expect([MAX_INDEX_ANSWER, MAX_SMALL_ANSWER, MAX_METRICS_ANSWER]).toEqual([
      4_194_304, 65_536, 1_048_576,
    ]);
    expect([ADMIN_READ_DEADLINE_MS, ADMIN_CHANGE_DEADLINE_MS]).toEqual([10_000, 35_000]);
  });
});

describe.each(READS)('the read of $name', ({ call, path, text, bound }) => {
  it('is one GET, with no body, query or credentials', async () => {
    const calls = answers(text);
    await call();
    expect(calls).toStrictEqual([
      [
        path,
        {
          method: 'GET',
          credentials: 'omit',
          cache: 'no-store',
          redirect: 'error',
          signal: expect.any(AbortSignal),
        },
      ],
    ]);
  });

  it('reads an answer of the most bytes and not one more', async () => {
    answers(sized(text, bound));
    expect(await call()).toMatchObject({ kind: 'read' });
    answers(sized(text, bound + 1));
    // Only the outcome is compared: a diff of a text this long would take minutes to write.
    const over = await call();
    expect(over.kind === 'failed' ? over.failure : over.kind).toBe('too-large');
  });

  it.each([
    ['another version', error('INTERNAL_ERROR', 2)],
    ['the server’s word that it does not read ours', error('UNSUPPORTED_VERSION')],
  ])('reports %s as a version mismatch', async (_, body) => {
    answers(body, 400);
    expect(await call()).toStrictEqual({ kind: 'version-mismatch' });
  });

  it.each<[string, string | null]>([
    ['an error document', error('BUSY')],
    ['an empty answer', null],
  ])('takes %s with another status for a refusal', async (_, body) => {
    answers(body, 502);
    expect(await call()).toStrictEqual(failure('refused'));
  });

  it('reports a failing network', async () => {
    serve(() => Promise.reject(new TypeError('failed')));
    expect(await call()).toStrictEqual(failure('network'));
  });

  it.each<[string, Answering]>([
    ['no answer', unanswered],
    ['a body that stops half way', stalled(200)],
  ])('gives %s up at the deadline and not before', async (_, answer) => {
    vi.useFakeTimers();
    serve(answer);
    let read: unknown;
    void call().then((found) => {
      read = found;
    });
    await vi.advanceTimersByTimeAsync(ADMIN_READ_DEADLINE_MS - 1);
    expect(read).toBeUndefined();
    await vi.advanceTimersByTimeAsync(1);
    expect(read).toStrictEqual(failure('overdue'));
  });

  it('leaves no timer behind', async () => {
    vi.useFakeTimers();
    answers(text);
    await call();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('sends nothing for a signal that is aborted, and ends for one that aborts', async () => {
    const calls = serve(unanswered);
    expect(await call(AbortSignal.abort())).toStrictEqual(failure('aborted'));
    expect(calls).toEqual([]);
    const controller = new AbortController();
    const ran = call(controller.signal);
    await new Promise((done) => setTimeout(done));
    controller.abort();
    expect(calls[0]?.[1].signal.aborted).toBe(true);
    expect(await ran).toStrictEqual(failure('aborted'));
  });

  it('gives nothing to a caller that aborted as the answer came', async () => {
    const controller = new AbortController();
    serve(() => {
      controller.abort();
      return new Response(text);
    });
    expect(await call(controller.signal)).toStrictEqual(failure('aborted'));
  });
});

describe('a body over the bound', () => {
  it('is asked for no further, and its cancel is not waited for', async () => {
    const piece = new Uint8Array(MAX_SMALL_ANSWER / 2).fill(0x20);
    const seen = { pulls: 0, cancelled: false };
    const body = new ReadableStream<Uint8Array>(
      {
        pull(stream) {
          if (++seen.pulls > 8) stream.close();
          else stream.enqueue(piece);
        },
        cancel() {
          seen.cancelled = true;
          return new Promise<void>(() => {});
        },
      },
      { highWaterMark: 0 },
    );
    answers(body);
    let read: unknown;
    void readHealth().then((found) => {
      read = found;
    });
    await new Promise((done) => setTimeout(done));
    expect(seen).toEqual({ pulls: 3, cancelled: true });
    expect(read).toStrictEqual(failure('too-large'));
  });
});

describe('what each read gives', () => {
  it('the indexes of the list', async () => {
    answers(LIST);
    expect(await listIndexes()).toStrictEqual({
      kind: 'read',
      indexes: [{ label: 'Person', property: 'name', indexId: 0, generation: 0, state: 'online' }],
    });
  });

  it('the job, its progress exact', async () => {
    answers(JOB.replace('"3"', '"9007199254740993"'));
    expect(await readIndexJob(0)).toMatchObject({
      kind: 'read',
      job: { jobId: 0, state: 'online', progress: 9_007_199_254_740_993n, error: null },
    });
  });

  it('the health', async () => {
    answers(HEALTH);
    expect(await readHealth()).toMatchObject({
      kind: 'read',
      health: { state: 'running', readiness: 'not_ready' },
    });
  });

  it('the metrics text as it came', async () => {
    answers(METRICS);
    expect(await readMetricsText()).toStrictEqual({ kind: 'read', text: METRICS });
  });

  it('a job the server does not have, and only for a job', async () => {
    answers(error('INDEX_JOB_NOT_FOUND'), 404);
    expect(await readIndexJob(9)).toStrictEqual({ kind: 'unknown-job' });
    expect(await listIndexes()).toStrictEqual(failure('refused'));
    expect(await readHealth()).toStrictEqual(failure('refused'));
    expect(await readMetricsText()).toStrictEqual(failure('refused'));
  });

  it.each([
    ['the list', listIndexes, LIST],
    ['a job', () => readIndexJob(0), JOB],
    ['health', readHealth, HEALTH],
  ])('another version of %s as a version mismatch', async (_, call, text) => {
    answers(text.replace('"format_version":3', '"format_version":4'));
    expect(await call()).toStrictEqual({ kind: 'version-mismatch' });
  });

  it.each([
    ['the list', listIndexes],
    ['a job', () => readIndexJob(0)],
    ['health', readHealth],
  ])('a page instead of %s as malformed', async (_, call) => {
    answers('<!doctype html>');
    expect(await call()).toStrictEqual(failure('malformed'));
  });

  it('bytes that are no UTF-8 as malformed', async () => {
    answers(Uint8Array.of(0x61, 0xff));
    expect(await readMetricsText()).toStrictEqual(failure('malformed'));
  });
});

describe.each(CHANGES)('$name', ({ call, method }) => {
  const run = () => call('Person', 'name');

  it(`is one ${method} of the names, as JSON and without credentials`, async () => {
    const calls = answers(DDL, 202);
    await run();
    expect(calls).toStrictEqual([
      [
        '/indexes',
        {
          method,
          headers: { 'Content-Type': 'application/json' },
          body: '{"label":"Person","property":"name","format_version":3}',
          credentials: 'omit',
          cache: 'no-store',
          redirect: 'error',
          signal: expect.any(AbortSignal),
        },
      ],
    ]);
  });

  it.each(['My Label', '', '1a', 'a-b', 'a)', 'é', 'a\n'])(
    'sends nothing for the name %j',
    async (name) => {
      const calls = answers(DDL, 202);
      expect(await call(name, 'name')).toStrictEqual({ kind: 'invalid-name' });
      expect(await call('Person', name)).toStrictEqual({ kind: 'invalid-name' });
      expect(calls).toEqual([]);
    },
  );

  it('is accepted with its job, or committed', async () => {
    answers(DDL, 202);
    expect(await run()).toStrictEqual({
      kind: 'accepted',
      jobId: 7,
      indexId: 0,
      generation: 0,
      state: 'building',
    });
    answers(COMMITTED, 200);
    expect(await run()).toStrictEqual({ kind: 'committed' });
  });

  it('keeps the index and its generation exactly, to the largest there is', async () => {
    const most = 4_294_967_295;
    answers(
      DDL.replace('"index_id":0', `"index_id":${most}`).replace(
        '"generation":0',
        `"generation":${most - 1}`,
      ),
      202,
    );
    expect(await run()).toMatchObject({ jobId: 7, indexId: most, generation: most - 1 });
  });

  it('takes every code the server has into account', () => {
    expect(CODES.map(([code]) => code)).toEqual([...ERROR_CODES]);
  });

  it.each(CODES)('answered %s is judged by it', async (code, _, fate) => {
    const calls = answers(error(code), 500);
    const expected: IndexChange = fate === 'refused' ? { kind: fate, code } : { kind: fate };
    expect(await run()).toStrictEqual(expected);
    expect(calls).toHaveLength(1);
  });

  it.each<[string, string, number]>([
    ['an older version', DDL.replace(':3', ':2'), 202],
    ['a newer version', COMMITTED.replace(':3', ':4'), 200],
    ['a refusal in another version', error('SYNTAX_ERROR', 2), 400],
  ])('answered in %s is a version mismatch', async (_, body, status) => {
    answers(body, status);
    expect(await run()).toStrictEqual({ kind: 'version-mismatch' });
  });

  it.each<[string, string | Uint8Array<ArrayBuffer> | null, number]>([
    ['an empty 502, as the guard gives', null, 502],
    ['an empty 403', null, 403],
    ['a page', '<!doctype html>', 400],
    ['nothing, with status 202', null, 202],
    ['bytes that are no UTF-8', Uint8Array.of(0xff), 202],
    ['a job with status 200', DDL, 200],
    ['committed with status 202', COMMITTED, 202],
    ['a job with status 201', DDL, 201],
    ['an error document with status 202', error('SYNTAX_ERROR'), 202],
  ])('answered with %s is unknown', async (_, body, status) => {
    const calls = answers(body, status);
    expect(await run()).toStrictEqual({ kind: 'unknown' });
    expect(calls).toHaveLength(1);
  });

  it('reads an answer of the most bytes and not one more', async () => {
    answers(sized(DDL, MAX_SMALL_ANSWER), 202);
    expect(await run()).toMatchObject({ kind: 'accepted' });
    answers(sized(DDL, MAX_SMALL_ANSWER + 1), 202);
    expect(await run()).toStrictEqual({ kind: 'unknown' });
    answers(sized(error('SYNTAX_ERROR'), MAX_SMALL_ANSWER + 1), 400);
    expect(await run()).toStrictEqual({ kind: 'unknown' });
  });

  it.each<[string, Answering]>([
    ['the network fails', () => Promise.reject(new TypeError('failed'))],
    ['the body breaks', broken],
  ])('is unknown, and sent once, when %s', async (_, answer) => {
    const calls = serve(answer);
    expect(await run()).toStrictEqual({ kind: 'unknown' });
    expect(calls).toHaveLength(1);
  });

  it.each<[string, Answering]>([
    ['no answer', unanswered],
    ['a body that stops half way', stalled(202)],
  ])('gives %s up at its deadline and not before, sent once', async (_, answer) => {
    vi.useFakeTimers();
    const calls = serve(answer);
    let done: IndexChange | undefined;
    void run().then((found) => {
      done = found;
    });
    await vi.advanceTimersByTimeAsync(ADMIN_CHANGE_DEADLINE_MS - 1);
    expect(done).toBeUndefined();
    await vi.advanceTimersByTimeAsync(1);
    expect(done).toStrictEqual({ kind: 'unknown' });
    expect(calls).toHaveLength(1);
    expect(vi.getTimerCount()).toBe(0);
  });
});
