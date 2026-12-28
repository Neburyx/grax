import { afterEach, describe, expect, it, vi } from 'vitest';
import { readSchema } from '../src/index.ts';
import {
  MAX_SCHEMA_ANSWER,
  MAX_SCHEMA_NAMES,
  SCHEMA_DEADLINE_MS,
  type SchemaRead,
} from '../src/schema.ts';

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

/** The text of `fixtures/v3/admin/schema.json` of the wire crate. */
const FIXTURE =
  '{"format_version":3,"labels":["Person"],"relationship_types":["KNOWS"],"property_keys":["name","age"]}';

const document = (labels: string[], types: string[] = [], keys: string[] = []) =>
  JSON.stringify({
    format_version: 3,
    labels,
    relationship_types: types,
    property_keys: keys,
  });

/** An error document; `message` must be the code's own for it to be read. */
const error = (code: string, message: string, version = 3) =>
  `{"format_version":${version},"code":"${code}","message":"${message}"}`;

type Init = RequestInit & { signal: AbortSignal };

function serve(answer: (signal: AbortSignal) => Response | Promise<Response>) {
  const calls: [string, Init][] = [];
  vi.stubGlobal('fetch', async (url: string, init: Init) => {
    calls.push([url, init]);
    return answer(init.signal);
  });
  return calls;
}

const answers = (body: ConstructorParameters<typeof Response>[0], status = 200) =>
  serve(() => new Response(body, { status }));

const failure = (of: Extract<SchemaRead, { kind: 'failed' }>['failure']) => ({
  kind: 'failed',
  failure: of,
});

/** A request with no answer, which only its abort ends, as with native fetch. */
const unanswered = (signal: AbortSignal) =>
  new Promise<Response>((_, reject) => {
    signal.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
  });

/** Headers and part of a body, which only the abort ends. */
const stalled = (signal: AbortSignal) =>
  new Response(
    new ReadableStream({
      start(stream) {
        stream.enqueue(new TextEncoder().encode('{"format_version":3'));
        signal.addEventListener('abort', () =>
          stream.error(new DOMException('aborted', 'AbortError')),
        );
      },
    }),
  );

/** A body given piece by piece, which counts what is asked of it. */
function counted(pieces: Uint8Array[], onCancel: () => void | Promise<void> = () => {}) {
  const seen = { pulls: 0, cancelled: false };
  const body = new ReadableStream<Uint8Array>(
    {
      pull(stream) {
        const piece = pieces[seen.pulls++];
        if (piece) stream.enqueue(piece);
        else stream.close();
      },
      cancel() {
        seen.cancelled = true;
        return onCancel();
      },
    },
    { highWaterMark: 0 },
  );
  return { body, seen };
}

describe('the read of the schema', () => {
  it('is one GET of /schema, with no body and no query', async () => {
    const calls = answers(FIXTURE);
    await readSchema();
    expect(calls).toStrictEqual([
      [
        '/schema',
        {
          cache: 'no-store',
          redirect: 'error',
          credentials: 'omit',
          signal: expect.any(AbortSignal),
        },
      ],
    ]);
  });

  it('gives the three lists of the server’s document, in its order', async () => {
    answers(FIXTURE);
    expect(await readSchema()).toStrictEqual({
      kind: 'read',
      schema: { labels: ['Person'], relationshipTypes: ['KNOWS'], propertyKeys: ['name', 'age'] },
    });
  });

  it('reads a document that comes in pieces cut within a character', async () => {
    const bytes = new TextEncoder().encode(document(['é€']));
    answers(counted(Array.from(bytes, (byte) => Uint8Array.of(byte))).body);
    expect(await readSchema()).toMatchObject({ schema: { labels: ['é€'] } });
  });

  it.each<[string, string, number]>([
    ['an older version', FIXTURE.replace(':3', ':2'), 200],
    ['a newer version', FIXTURE.replace(':3', ':4'), 200],
    ['a newer version holding what is not known', '{"format_version":4,"other":1}', 200],
    ['a refusal in another version', error('INTERNAL_ERROR', 'The operation failed.', 2), 500],
    [
      'the server’s word that it does not read ours',
      error('UNSUPPORTED_VERSION', 'The wire format version is not supported.'),
      400,
    ],
  ])('reports %s as a version mismatch', async (_, text, status) => {
    answers(text, status);
    expect(await readSchema()).toStrictEqual({ kind: 'version-mismatch' });
  });

  it.each<[string, string | null, number]>([
    ['a whole schema with status 500', FIXTURE, 500],
    ['a whole schema with status 201', FIXTURE, 201],
    ['an empty 502, as the guard gives', null, 502],
    ['a busy server', error('BUSY', 'The database is busy; try again later.'), 429],
  ])('takes %s for a refusal', async (_, body, status) => {
    answers(body, status);
    expect(await readSchema()).toStrictEqual(failure('refused'));
  });

  const bytesOf = (text: string) => new TextEncoder().encode(text);
  const badUtf8 = bytesOf(document(['a?b']));
  badUtf8[badUtf8.indexOf(0x3f)] = 0xff;

  it.each<[string, string | Uint8Array<ArrayBuffer> | null]>([
    ['no body', null],
    ['a page', '<!doctype html>'],
    ['a byte order mark', `\ufeff${FIXTURE}`],
    ['bytes that are no UTF-8', badUtf8],
    ['a number for a name', FIXTURE.replace('"KNOWS"', '1')],
    ['an object for a list', FIXTURE.replace('["KNOWS"]', '{}')],
    ['a list left out', FIXTURE.replace('"relationship_types":["KNOWS"],', '')],
    ['a member more', FIXTURE.replace('{', '{"indexes":[],')],
    ['a member named __proto__', FIXTURE.replace('{', '{"__proto__":{},')],
    ['a member twice', FIXTURE.replace('{', '{"labels":[],')],
    ['100,000 arrays opened and not closed', '['.repeat(100_000)],
    ['a raw control character in a name', FIXTURE.replace('KNOWS', 'KN\u0001OWS')],
  ])('refuses as malformed %s', async (_, body) => {
    answers(body);
    expect(await readSchema()).toStrictEqual(failure('malformed'));
  });

  it('keeps names that an object has, and the empty one, each once in its list', async () => {
    const odd = ['__proto__', 'constructor', 'toString', 'hasOwnProperty', '', '<b>\u202e\u0000'];
    answers(document([...odd, ...odd], [...odd], ['b', '10', 'a', '2', 'b']));
    expect(await readSchema()).toStrictEqual({
      kind: 'read',
      schema: { labels: odd, relationshipTypes: odd, propertyKeys: ['b', '10', 'a', '2'] },
    });
  });
});

describe('the bounds', () => {
  const EMPTY = document(['']).length;
  const sized = (bytes: number) => document(['x'.repeat(bytes - EMPTY)]);

  it('are 4 MiB, 50,000 names and 10 s', () => {
    expect([MAX_SCHEMA_ANSWER, MAX_SCHEMA_NAMES, SCHEMA_DEADLINE_MS]).toEqual([
      4_194_304, 50_000, 10_000,
    ]);
  });

  it('reads a document of exactly the most bytes', async () => {
    const text = sized(MAX_SCHEMA_ANSWER);
    expect(text).toHaveLength(MAX_SCHEMA_ANSWER);
    answers(text);
    expect(await readSchema()).toMatchObject({ kind: 'read' });
  });

  it.each([200, 500])('asks for no more of a body over it, with status %i', async (status) => {
    const half = new Uint8Array(MAX_SCHEMA_ANSWER / 2).fill(0x20);
    const { body, seen } = counted([half, half, Uint8Array.of(0x20), half, half]);
    answers(body, status);
    expect(await readSchema()).toStrictEqual(failure('too-large'));
    expect(seen).toEqual({ pulls: 3, cancelled: true });
  });

  it.each<[string, () => Promise<void>]>([
    ['fails', () => Promise.reject(new TypeError('failed'))],
    ['never settles', () => new Promise<void>(() => {})],
  ])('reports a body over it when the cancel %s', async (_, onCancel) => {
    const { body, seen } = counted([new Uint8Array(MAX_SCHEMA_ANSWER + 1)], onCancel);
    answers(body);
    let read: SchemaRead | undefined;
    void readSchema().then((found) => {
      read = found;
    });
    await new Promise((done) => setTimeout(done));
    expect(seen.cancelled).toBe(true);
    expect(read).toStrictEqual(failure('too-large'));
  });

  it('counts bytes and not characters', async () => {
    const text = document(['é'.repeat(MAX_SCHEMA_ANSWER / 2)]);
    expect(text.length).toBeLessThan(MAX_SCHEMA_ANSWER);
    answers(text);
    expect(await readSchema()).toStrictEqual(failure('too-large'));
  });

  const names = (count: number) => Array.from({ length: count }, (_, at) => `n${at}`);

  it('reads the most names, over the three lists', async () => {
    answers(document(names(20_000), names(20_000), names(10_000)));
    const read = await readSchema();
    expect(read.kind === 'read' && read.schema.propertyKeys.length).toBe(10_000);
  });

  it.each<[string, string]>([
    ['one more', document(names(20_000), names(20_000), names(10_001))],
    ['one more that is all one name', document(Array<string>(50_001).fill('a'))],
  ])('takes none of %s', async (_, text) => {
    answers(text);
    expect(await readSchema()).toStrictEqual(failure('too-large'));
  });

  it.each<[string, (signal: AbortSignal) => Response | Promise<Response>]>([
    ['no answer', unanswered],
    ['a body that stops half way', stalled],
  ])('gives %s up at the deadline and not before', async (_, answer) => {
    vi.useFakeTimers();
    serve(answer);
    let read: SchemaRead | undefined;
    void readSchema().then((found) => {
      read = found;
    });
    await vi.advanceTimersByTimeAsync(SCHEMA_DEADLINE_MS - 1);
    expect(read).toBeUndefined();
    await vi.advanceTimersByTimeAsync(1);
    expect(read).toStrictEqual(failure('overdue'));
  });

  it.each<[string, () => Response | Promise<Response>]>([
    ['a schema', () => new Response(FIXTURE)],
    ['a body over the bound', () => new Response(new Uint8Array(MAX_SCHEMA_ANSWER + 1))],
    ['a fetch that fails', () => Promise.reject(new TypeError('failed'))],
  ])('leaves no timer behind after %s', async (_, answer) => {
    vi.useFakeTimers();
    serve(answer);
    await readSchema();
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe('an abort, and a failing network', () => {
  it('sends nothing for a signal that is aborted', async () => {
    const calls = answers(FIXTURE);
    expect(await readSchema(AbortSignal.abort())).toStrictEqual(failure('aborted'));
    expect(calls).toEqual([]);
  });

  it.each<[string, (signal: AbortSignal) => Response | Promise<Response>]>([
    ['the request', unanswered],
    ['the body', stalled],
  ])('ends %s when the caller aborts', async (_, answer) => {
    const calls = serve(answer);
    const controller = new AbortController();
    const ran = readSchema(controller.signal);
    await new Promise((done) => setTimeout(done));
    controller.abort();
    // At once, and not when the deadline would have ended it.
    expect(calls[0]?.[1].signal.aborted).toBe(true);
    expect(await ran).toStrictEqual(failure('aborted'));
  });

  it('gives no schema to a caller that aborted as it came', async () => {
    const controller = new AbortController();
    serve(() => {
      controller.abort();
      return new Response(FIXTURE);
    });
    expect(await readSchema(controller.signal)).toStrictEqual(failure('aborted'));
  });

  it.each<[string, () => Response | Promise<Response>]>([
    ['a fetch that fails', () => Promise.reject(new TypeError('failed'))],
    [
      'a body that breaks',
      () =>
        new Response(
          new ReadableStream({ start: (stream) => stream.error(new TypeError('broken')) }),
        ),
    ],
  ])('reports %s as the network', async (_, answer) => {
    serve(answer);
    expect(await readSchema()).toStrictEqual(failure('network'));
  });
});
