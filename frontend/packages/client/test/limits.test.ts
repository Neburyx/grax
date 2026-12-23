import { afterEach, describe, expect, it, vi } from 'vitest';
import { execute } from '../src/execute.ts';
import type { WorkerPort } from '../src/index.ts';
import type { FromWorker, RunEnd } from '../src/protocol.ts';
import { closeClients, createClient } from './clients.ts';

afterEach(closeClients);

const HANDLE = 'ABEiM0RVZneImaq7zN3u_w';
// The limits and every length here are written out, not taken from the client.
const MOST_ROWS = 10_000;
const MOST_BYTES = 52_428_800;
const MAX_RECORD = 1_048_576;
/** 54 bytes, the newline included. */
const HEADER = '{"kind":"header","format_version":2,"columns":["é"]}\n';
const meta = `"format_version":2,"handle":"${HANDLE}"`;
const clean = (rows: number) =>
  `{"kind":"terminal",${meta},"body":{"kind":"clean","stats":{"rows_returned":${rows}}}}\n`;

const encode = (text: string) => new TextEncoder().encode(text);
/** A document made `length` bytes long by spaces before its last brace. */
function sized(document: string, length: number): string {
  const short = length - encode(document).length;
  return `${document.slice(0, -2)}${' '.repeat(short)}}\n`;
}
/** A row of this many bytes, at least 32, with a character of three bytes in it. */
const row = (length: number) => sized('{"kind":"row","values":["€"]}\n', length);
const small = '{"kind":"row","values":[1]}\n';

/** Lines, each a text and how often it comes, as pieces that cut records and characters apart. */
function piecesOf(lines: [string, number][], size = 65_521) {
  const coded = lines.map(([text, times]) => [encode(text), times] as const);
  const all = new Uint8Array(coded.reduce((sum, [line, times]) => sum + line.length * times, 0));
  let at = 0;
  for (const [line, times] of coded) {
    for (let n = 0; n < times; n++, at += line.length) all.set(line, at);
  }
  return Array.from({ length: Math.ceil(all.length / size) }, (_, n) =>
    all.subarray(n * size, (n + 1) * size),
  );
}

/** An answer given out piece by piece, and only as it is asked for. */
function answer(pieces: Uint8Array[]) {
  const read = { pulled: 0, cancels: 0, signal: undefined as AbortSignal | undefined };
  const body = new ReadableStream<Uint8Array>(
    {
      pull(stream) {
        const piece = pieces[read.pulled];
        if (!piece) return stream.close();
        read.pulled++;
        stream.enqueue(piece);
      },
    },
    // Nothing is taken ahead of the reader, so what was pulled is what was read.
    { highWaterMark: 0 },
  );
  vi.stubGlobal('fetch', async (url: string, { signal }: { signal: AbortSignal }) => {
    if (url === '/query/cancel') {
      read.cancels++;
      return new Response('{"format_version":2}');
    }
    read.signal = signal;
    return new Response(body);
  });
  return read;
}

const start = { type: 'start', runId: 1, queryHandle: HANDLE, body: '' } as const;

/**
 * What the page is posted: the header's length, the rows' lengths and the end; the order of the
 * messages; and whether the request had been broken off when the end was posted.
 */
async function received(lines: [string, number][]) {
  const read = answer(piecesOf(lines));
  const got = { header: 0, rows: 0, bytes: 0, end: undefined as RunEnd | undefined };
  const order: string[] = [];
  let abortedAtEnd: boolean | undefined;
  await execute(start, new AbortController().signal, (message) => {
    order.push(message.type);
    if (message.type === 'header') got.header = message.bytes;
    else if (message.type === 'end') {
      got.end = message.end;
      abortedAtEnd = read.signal?.aborted;
    } else if (message.type === 'rows') {
      got.rows += message.rows.length;
      for (const bytes of message.bytes) got.bytes += bytes;
    }
  });
  // One end, with every batch that is kept posted before it, and only the release after it.
  expect(order.filter((type) => type === 'end' || type === 'released')).toEqual([
    'end',
    'released',
  ]);
  expect(order.slice(-2)).toEqual(['end', 'released']);
  return { ...got, read, abortedAtEnd };
}

afterEach(() => vi.unstubAllGlobals());

/** A stream whose terminal is clean and declares the rows that came. */
const complete = (rows: number) => ({
  kind: 'stream',
  status: 200,
  end: { delivered: rows, lone: false, body: { kind: 'clean', rowsReturned: BigInt(rows) } },
});
const failed = (failure: string) => ({ kind: 'failure', failure, status: 200 });
const cut = (limit: string, rows: number, bytes: number) => ({
  kind: 'cut',
  status: 200,
  limit,
  rows,
  bytes,
});

// 54 + 49 * 1,048,576 + 1,048,522 is the limit exactly.
const fullBytes: [string, number][] = [
  [HEADER, 1],
  [row(MAX_RECORD), 49],
  [row(1_048_522), 1],
];
// 54 + 9,999 * 5,242 + 13,988 is the limit exactly, in exactly as many rows as may be kept.
const fullBoth: [string, number][] = [
  [HEADER, 1],
  [row(5_242), 9_999],
  [row(13_988), 1],
];
const fullRows: [string, number][] = [
  [HEADER, 1],
  [small, MOST_ROWS],
];

describe('the limits of a streamed answer', () => {
  it.each<[string, [string, number][], number, number]>([
    ['the row limit', fullRows, MOST_ROWS, 54 + 28 * MOST_ROWS],
    ['the byte limit', fullBytes, 50, MOST_BYTES],
    ['both limits', fullBoth, MOST_ROWS, MOST_BYTES],
  ])('is complete at %s', async (_, lines, rows, bytes) => {
    const got = await received([...lines, [clean(rows), 1]]);
    expect(got.end).toMatchObject(complete(rows));
    expect([got.rows, got.header + got.bytes]).toEqual([rows, bytes]);
  });

  it.each<[string, [string, number][], object, number]>([
    [
      'one row beyond the row limit',
      [...fullRows, [small, 1]],
      cut('rows', MOST_ROWS, 54 + 28 * MOST_ROWS),
      5,
    ],
    [
      'one byte beyond the byte limit',
      [
        [HEADER, 1],
        [row(MAX_RECORD), 49],
        [row(1_048_523), 1],
      ],
      // The 49 rows that stay.
      cut('bytes', 49, 51_380_278),
      801,
    ],
    ['one row beyond both', [...fullBoth, [row(32), 1]], cut('rows', MOST_ROWS, MOST_BYTES), 801],
    [
      'one byte beyond, with the last row that may be kept',
      [
        [HEADER, 1],
        [row(5_242), 9_999],
        [row(13_989), 1],
      ],
      cut('bytes', 9_999, 52_414_812),
      801,
    ],
  ])('cuts %s and posts nothing of that row', async (_, lines, end, pulls) => {
    // Right behind it is what would fail the run if it were read, and then much more.
    const got = await received([...lines, ['nonsense\n', 1], [small, 100_000]]);
    expect(got.end).toStrictEqual(end);
    const { rows, bytes } = end as { rows: number; bytes: number };
    expect([got.rows, got.header + got.bytes]).toEqual([rows, bytes]);
    expect(got.abortedAtEnd).toBe(true);
    expect(got.read.cancels).toBe(1);
    // The pieces of 65,521 bytes up to the one that ends the row past the limit, and no more: that
    // row ends at byte 280,082 in the first case and just past 52,428,800 in the others.
    expect(got.read.pulled).toBe(pulls);
  });

  const bad: [string, string, string][] = [
    ['malformed', '{"kind":"row","values":[tru]}\n', 'malformed'],
    ['of another width', '{"kind":"row","values":[1,2]}\n', 'malformed'],
    ['over the length of a record', row(MAX_RECORD + 1), 'too-large'],
  ];
  const limits: [string, [string, number][], number][] = [
    ['row', fullRows, MOST_ROWS],
    ['byte', fullBytes, 50],
  ];
  for (const [limit, lines, rows] of limits) {
    it.each(bad)(`fails on a row past the ${limit} limit that is %s`, async (_, line, failure) => {
      const got = await received([...lines, [line, 1], [clean(rows + 1), 1]]);
      expect(got.end).toStrictEqual(failed(failure));
      expect(got.rows).toBe(rows);
    });

    it.each<[string, string, object]>([
      ['clean', clean(rows), complete(rows)],
      ['malformed', '{"kind":"terminal"}\n', failed('malformed')],
      ['over the length of a record', sized(clean(rows), MAX_RECORD + 1), failed('too-large')],
      ['of another count', clean(rows + 1), failed('malformed')],
    ])(`judges at the ${limit} limit a terminal that is %s`, async (_, terminal, end) => {
      const got = await received([...lines, [terminal, 1]]);
      expect(got.end).toMatchObject(end);
      expect(got.rows).toBe(rows);
    });
  }

  it('reads on while the page takes nothing', async () => {
    const pieces = piecesOf(
      [
        [HEADER, 1],
        [small, 100_000],
      ],
      4_096,
    );
    const read = answer(pieces);
    const waiting: FromWorker[] = [];
    void execute(start, new AbortController().signal, (message) => waiting.push(message));
    await vi.waitFor(() => expect(waiting.at(-1)?.type).toBe('released'), { timeout: 30_000 });
    expect(waiting.filter(({ type }) => type === 'end' || type === 'released')).toHaveLength(2);
    expect(waiting.at(-2)).toMatchObject({ type: 'end', end: { kind: 'cut', rows: MOST_ROWS } });
    expect(read.cancels).toBe(1);
    // The row past the limit ends at byte 54 + 28 * 10,001 = 280,082, in the 69th piece of 4,096.
    expect(read.pulled).toBe(69);
  });

  it('reads on past a batch while the page takes nothing', async () => {
    // Twelve rows of a quarter of a megabyte in pieces of six: batches are posted within a piece.
    const lines: [string, number][] = [
      [HEADER, 1],
      [row(MAX_RECORD / 4), 12],
      [clean(12), 1],
    ];
    const read = answer(piecesOf(lines, 6 * (MAX_RECORD / 4) + 54));
    const waiting: FromWorker[] = [];
    void execute(start, new AbortController().signal, (message) => waiting.push(message));
    await vi.waitFor(() => expect(waiting.at(-1)?.type).toBe('released'), { timeout: 30_000 });
    expect(waiting.map((message) => message.type)).toEqual([
      'response',
      'header',
      ...Array(6).fill('rows'),
      'end',
      'released',
    ]);
    expect(waiting.at(-2)).toMatchObject({ end: complete(12) });
    // All of it: 3,145,728 bytes of rows and a terminal, in pieces of 1,572,918.
    expect(read.pulled).toBe(3);
  });
});

describe('a finished answer', () => {
  /** A table of numbered rows; `past` replaces the row that follows the last that is kept. */
  const table = (kind: string, rows: number, past?: string) => {
    const all = Array.from({ length: rows }, (_, at) => `[${at}]`);
    if (past) all[10_000] = past;
    return `{${meta},"body":{"kind":"${kind}","columns":["a"],"rows":[${all.join()}],"stats":{"rows_returned":${rows}}}}\n`;
  };
  const numbered = (rows: number) =>
    Array.from({ length: rows }, (_, at) => [{ type: 'int', value: at }]);

  it.each<[string, number, number, number]>([
    ['rows', 10_000, 10_000, 0],
    ['rows', 10_001, 10_000, 1],
    ['write', 10_000, 10_000, 0],
    ['write', 10_001, 10_000, 1],
    ['write', 12_000, 10_000, 2_000],
  ])('of kind %s with %i rows keeps %i and drops %i', async (kind, rows, kept, dropped) => {
    const { end } = await received([[table(kind, rows), 1]]);
    expect(end).toMatchObject({
      kind: 'response',
      rowsDropped: dropped,
      response: { body: { kind } },
    });
    const body = (end as { response: { body: { rows: unknown[] } } }).response.body;
    expect(body.rows).toEqual(numbered(kept));
  });

  it.each<[string, string]>([
    ['rows', '[tru]'],
    ['rows', '[1,2]'],
    ['write', '[tru]'],
    ['write', '[1,2]'],
  ])('of kind %s is decoded whole: a bad row past those kept, %s, fails it', async (kind, past) => {
    const { end } = await received([[table(kind, 10_001, past), 1]]);
    expect(end).toStrictEqual(failed('malformed'));
  });

  it.each<[string, string, object]>([
    [
      'ddl',
      '"job_id":1,"index_id":2,"generation":3,"state":"building"',
      { jobId: 1, indexId: 2, generation: 3, state: 'building' },
    ],
    ['plan', '"plan":{"segments":[]}', { plan: { segments: [] } }],
    ['committed', '', {}],
  ])('of kind %s is left as it came, with nothing dropped', async (kind, sent, body) => {
    const members = sent && `,${sent}`;
    const { end } = await received([[`{${meta},"body":{"kind":"${kind}"${members}}}\n`, 1]]);
    expect(end).toStrictEqual({
      kind: 'response',
      status: 200,
      rowsDropped: 0,
      response: { handle: HANDLE, effectiveDeadline: null, body: { kind, ...body } },
    });
  });
});

describe('what the page takes', () => {
  function setup() {
    const port: WorkerPort = {
      postMessage() {},
      terminate: vi.fn(),
      onmessage: null,
      onerror: null,
      onmessageerror: null,
    };
    const sink = { header: vi.fn(), rows: vi.fn() };
    const run = createClient(() => port).start({ statement: 'RETURN 1', mode: 'write' }, sink);
    // As with a `Worker`, nothing comes once it is ended.
    const say = (message: object) =>
      vi.mocked(port.terminate).mock.calls.length ||
      port.onmessage?.({ data: { runId: run.id, ...message } as FromWorker });
    say({ type: 'response', status: 200 });
    return { run, sink, say };
  }
  const header = (bytes = 54) => ({ type: 'header', columns: ['n'], bytes });
  const rows = (count: number, bytes: number) => ({
    type: 'rows',
    rows: Array.from({ length: count }, () => [1]),
    bytes: Array.from({ length: count }, () => bytes),
  });
  const end = (value: object) => ({ type: 'end', end: { status: 200, ...value } });
  const broken = { kind: 'failure', failure: 'worker', state: 'unknown' };

  /** 54 bytes of header and 48 rows as long as a record: 50,331,702 bytes. */
  const most = [header(), rows(48, MAX_RECORD)];

  it.each<[string, object[], number, number]>([
    ['a header longer than a record', [header(MAX_RECORD + 1)], 0, 0],
    ['a row longer than a record', [header(), rows(1, MAX_RECORD + 1)], 1, 0],
    ['a row over the row limit', [header(), rows(MOST_ROWS, 28), rows(1, 28)], 1, 1],
    ['a batch over the row limit', [header(), rows(MOST_ROWS + 1, 28)], 1, 0],
    // 2,097,098 bytes are left after `most`.
    ['rows over the byte limit', [...most, rows(1, MAX_RECORD), rows(1, 1_048_523)], 1, 2],
  ])('refuses %s before the caller gets it', async (_, messages, headers, batches) => {
    const { run, sink, say } = setup();
    for (const message of messages) say(message);
    expect(await run.done).toMatchObject(broken);
    expect(sink.header).toHaveBeenCalledTimes(headers);
    expect(sink.rows).toHaveBeenCalledTimes(batches);
  });

  // A row could pass the byte limit only past 52,428,800 - 1,048,576 = 51,380,224 bytes.
  it.each<[string, object[], object]>([
    ['rows', [header(), rows(MOST_ROWS, 28)], cut('rows', MOST_ROWS, 280_054)],
    ['bytes', [...most, rows(1, 1_048_523)], cut('bytes', 49, 51_380_225)],
    [
      'bytes, a row short of the row limit',
      [header(), rows(9_999, 5_200)],
      cut('bytes', 9_999, 51_994_854),
    ],
  ])('takes a cut at the limit of %s that counts what it got', async (_, messages, value) => {
    const { run, say } = setup();
    for (const message of messages) say(message);
    say(end(value));
    expect(await run.done).toStrictEqual({ ...value, state: 'cut' });
  });

  const got = [header(), rows(2, 100)];
  const response = (body: object, rowsDropped: unknown) =>
    end({ kind: 'response', response: { body }, rowsDropped });
  const list = (count: number) => Array.from({ length: count }, () => [1]);
  const table = (count: number, dropped: unknown) =>
    response({ kind: 'rows', rows: list(count) }, dropped);
  it.each<[string, object[]]>([
    ['a cut without a header', [end(cut('bytes', 0, 0))]],
    ['a cut of other rows', [...most, rows(1, 1_048_523), end(cut('bytes', 48, 51_380_225))]],
    ['a cut of other bytes', [...most, rows(1, 1_048_523), end(cut('bytes', 49, 51_380_226))]],
    ['a cut of no limit', [...got, end(cut('time', 2, 254))]],
    ['a row cut before the row limit', [...got, end(cut('rows', 2, 254))]],
    [
      'a byte cut with room for any record',
      [...most, rows(1, 1_048_522), end(cut('bytes', 49, 51_380_224))],
    ],
    [
      'a byte cut at the row limit',
      [header(), rows(MOST_ROWS, 5_200), end(cut('bytes', MOST_ROWS, 52_000_054))],
    ],
    ['more rows of an answer than may be kept', [table(MOST_ROWS + 1, 0)]],
    ['a response that does not say what it dropped', [table(1, undefined)]],
    ['rows dropped below none', [table(MOST_ROWS, -1)]],
    ['part of a row dropped', [table(MOST_ROWS, 1.5)]],
    ['more rows than can be counted', [table(MOST_ROWS, Number.MAX_SAFE_INTEGER)]],
    ['rows dropped from an answer that had room', [table(3, 1)]],
    [
      'a write whose rows are no list',
      [response({ kind: 'write', rows: 'x'.repeat(MOST_ROWS) }, 1)],
    ],
    ['a table without rows', [response({ kind: 'rows' }, 0)]],
    ['a committed answer with rows', [response({ kind: 'committed', rows: list(MOST_ROWS) }, 1)]],
    [
      'a committed answer with rows and none dropped',
      [response({ kind: 'committed', rows: [] }, 0)],
    ],
    ['a committed answer with rows dropped', [response({ kind: 'committed' }, 1)]],
    ['an index job with rows dropped', [response({ kind: 'ddl' }, 1)]],
    ['a plan with rows dropped', [response({ kind: 'plan' }, 1)]],
    ['a response of no kind', [response({ kind: 'table' }, 0)]],
  ])('takes %s for a broken worker', async (_, messages) => {
    const { run, say } = setup();
    for (const message of messages) say(message);
    expect(await run.done).toMatchObject(broken);
  });

  it('takes an answer at the row limit with rows dropped', async () => {
    const { run, say } = setup();
    say(table(MOST_ROWS, 5));
    expect(await run.done).toMatchObject({ kind: 'response', rowsDropped: 5, state: 'complete' });
  });
});
