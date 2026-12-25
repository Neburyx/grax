import { afterEach, describe, expect, it, vi } from 'vitest';
import { execute } from '../src/execute.ts';
import type { FromWorker } from '../src/protocol.ts';

const HANDLE = 'ABEiM0RVZneImaq7zN3u_w';
// The limits the client is held to, written out here and not taken from it.
const MAX_RECORD = 1_048_576;
const MAX_ANSWER = 10_485_760;
const BATCH = 524_288;
const meta = `"format_version":3,"handle":"${HANDLE}"`;
const header = '{"kind":"header","format_version":3,"columns":["é"]}\n';
const row = '{"kind":"row","values":[1]}\n';
const clean = (rows: number) =>
  `{"kind":"terminal",${meta},"body":{"kind":"clean","stats":{"rows_returned":${rows}}}}\n`;
const failed = `{"kind":"terminal",${meta},"body":{"kind":"error","code":"SYNTAX_ERROR","message":"The statement is not valid."}}\n`;
const reason = (rows: number) =>
  `{"kind":"terminal",${meta},"body":{"kind":"reason","reason":"deadline","stats":{"rows_returned":${rows}}}}\n`;
const refused =
  '{"format_version":3,"code":"SYNTAX_ERROR","message":"The statement is not valid."}';
const response = `{${meta},"body":{"kind":"committed"}}`;

/** A header whose column name holds a byte that no UTF-8 text has. */
const notUtf8 = new TextEncoder().encode(header).map((byte) => (byte === 0xc3 ? 0xff : byte));

/** Runs against an answer that arrives in these pieces, and returns what was posted. */
async function run(pieces: (string | Uint8Array)[], status = 200, signal?: AbortSignal) {
  const body = new ReadableStream({
    start(stream) {
      for (const piece of pieces) {
        stream.enqueue(typeof piece === 'string' ? new TextEncoder().encode(piece) : piece);
      }
      stream.close();
    },
  });
  const asked = vi.fn(async () => new Response(body, { status }));
  vi.stubGlobal('fetch', asked);
  const posted: FromWorker[] = [];
  await execute(
    { type: 'start', runId: 7, queryHandle: HANDLE, body: 'the body' },
    signal ?? new AbortController().signal,
    (message) => posted.push(message),
  );
  return { asked, body, posted, end: ending(posted) };
}

const types = (posted: FromWorker[]) => posted.map((message) => message.type);

/** How a run ended: one `end` and one `released`, in that order, and the release last. */
function ending(posted: FromWorker[]) {
  const closing = (type: string) => type === 'end' || type === 'released';
  expect(types(posted).filter(closing)).toEqual(['end', 'released']);
  expect(types(posted).slice(-2)).toEqual(['end', 'released']);
  const end = posted.at(-2);
  return end?.type === 'end' ? end.end : undefined;
}

afterEach(() => vi.unstubAllGlobals());

describe('a run in the worker', () => {
  it.each<[string, string, object]>([
    [
      'a plan with a number past a double',
      `{${meta},"body":{"kind":"plan","plan":{"segments":[{"id":9007199254740993,"name":"Unit","args":[],"children":[]}]}}}`,
      { kind: 'response', response: { body: { plan: { segments: [{ id: 9007199254740993n }] } } } },
    ],
    [
      'rows with a float',
      `{${meta},"body":{"kind":"rows","columns":["a"],"rows":[[1.0]],"stats":{"rows_returned":1}}}`,
      { kind: 'response', response: { body: { rows: [[{ type: 'float', text: '1.0' }]] } } },
    ],
  ])('reads %s without handing the document to JSON.parse', async (_, body, end) => {
    const parse = vi.spyOn(JSON, 'parse');
    try {
      expect((await run([body])).end).toMatchObject(end);
      // At most single tokens of it, such as a string with escapes.
      // The test runner parses its own files meanwhile: only the answer's are looked for.
      expect(parse.mock.calls.filter(([text]) => text.startsWith('{"format_version"'))).toEqual([]);
    } finally {
      parse.mockRestore();
    }
  });

  it('has posted the rows before the connection breaks', async () => {
    const pieces = [new TextEncoder().encode(`${header}${row}`)];
    const posted: FromWorker[] = [];
    let atBreak: string[] = [];
    const reading = {
      // Asked only when a read waits, so that the piece before has been dealt with.
      pull(stream: ReadableStreamDefaultController<Uint8Array>) {
        const piece = pieces.shift();
        if (piece) return stream.enqueue(piece);
        atBreak = posted.map((message) => message.type);
        stream.error(new TypeError('network'));
      },
    };
    const body = new ReadableStream<Uint8Array>(reading, { highWaterMark: 0 });
    vi.stubGlobal('fetch', async () => new Response(body));
    await execute(
      { type: 'start', runId: 7, queryHandle: HANDLE, body: 'the body' },
      new AbortController().signal,
      (message) => posted.push(message),
    );
    expect(atBreak).toEqual(['response', 'header', 'rows']);
    expect(posted.map((message) => message.type)).toEqual([...atBreak, 'end', 'released']);
    expect(ending(posted)).toMatchObject({ kind: 'failure', failure: 'network', status: 200 });
  });

  it('asks for NDJSON', async () => {
    const { asked } = await run([response]);
    expect(asked).toHaveBeenCalledWith('/query', expect.objectContaining({ body: 'the body' }));
    expect(asked.mock.calls[0]).toMatchObject([
      '/query',
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Accept: 'application/x-ndjson' },
      },
    ]);
  });

  it('posts the header, the rows of each piece and the end, with exact byte lengths', async () => {
    const bytes = new TextEncoder().encode(`${header}${row}`);
    // Cut inside the two bytes of the column name.
    const cut = bytes.indexOf(0xc3) + 1;
    const pieces = [bytes.subarray(0, cut), bytes.subarray(cut), row, clean(2)];
    const { posted, end } = await run(pieces);
    expect(posted.map((message) => message.type)).toEqual([
      'response',
      'header',
      'rows',
      'rows',
      'end',
      'released',
    ]);
    expect(posted[1]).toMatchObject({ columns: ['é'], bytes: header.length + 1 });
    expect(posted[2]).toMatchObject({ bytes: [row.length] });
    expect(end).toMatchObject({
      kind: 'stream',
      status: 200,
      end: { delivered: 2, body: { kind: 'clean', rowsReturned: 2n } },
    });
  });

  it.each<[string, string[], string]>([
    ['a clean stream', [header, row, clean(1)], 'stream'],
    ['a stream that failed', [header, failed], 'stream'],
    ['a stream ended for a reason', [header, row, reason(1)], 'stream'],
    ['a lone terminal', [failed], 'terminal'],
    ['a lone reason', [reason(0)], 'terminal'],
    ['an error document', [refused], 'refused'],
    ['a response', [response], 'response'],
    ['a response with its newline', [`${response}\n`], 'response'],
  ])('reads %s by its shape, whatever the status', async (_, pieces, kind) => {
    for (const status of [200, 400, 500]) {
      expect((await run(pieces, status)).end).toMatchObject({ kind, status });
    }
  });

  it.each<[string, (string | Uint8Array)[]]>([
    ['nothing', []],
    ['text that is not JSON', ['<html>']],
    ['bytes that are not UTF-8', [notUtf8, clean(0)]],
    ['no terminal', [header, row]],
    ['a terminal without its newline', [header, clean(0).trimEnd()]],
    ['a row count that does not match', [header, row, clean(2)]],
    ['a record after the terminal', [header, clean(0), row]],
    ['a second document', [`${refused}\n`, refused]],
    ['another handle', [response.replace(HANDLE, 'AAAAAAAAAAAAAAAAAAAAAA')]],
    ['another handle in a terminal', [failed.replace(HANDLE, 'AAAAAAAAAAAAAAAAAAAAAA')]],
    ['no handle in a response', [response.replace(`"${HANDLE}"`, 'null')]],
  ])('calls %s malformed', async (_, pieces) => {
    expect((await run(pieces)).end).toEqual({
      kind: 'failure',
      failure: 'malformed',
      status: 200,
    });
  });

  it.each<[string, string, boolean]>([
    ['cancels the request when the answer is refused', `${header}nonsense\n`, true],
    ['cancels nothing when the answer is whole', response, false],
  ])('lets go of the body and %s', async (_, text, cancelled) => {
    const { asked, body } = await run([text]);
    const [[, init]] = asked.mock.calls as unknown as [[string, RequestInit]];
    expect(init.signal?.aborted).toBe(cancelled);
    expect(body.locked).toBe(false);
  });

  it('tells a lost connection and an abort apart, and says nothing else', async () => {
    const lost = vi.fn(async () => Promise.reject(new TypeError('to /query: RETURN secret')));
    for (const [signal, failure] of [
      [new AbortController().signal, 'network'],
      [AbortSignal.abort(), 'aborted'],
    ] as const) {
      vi.stubGlobal('fetch', lost);
      const posted: FromWorker[] = [];
      const start = { type: 'start', runId: 1, queryHandle: HANDLE, body: '' } as const;
      await execute(start, signal, (message) => posted.push(message));
      expect(posted).toEqual([
        { type: 'end', runId: 1, end: { kind: 'failure', failure, status: null } },
        { type: 'released', runId: 1 },
      ]);
    }
  });
});

const other = (document: string) => document.replace('"format_version":3', '"format_version":4');
const unread = '"code":"UNSUPPORTED_VERSION","message":"The wire format version is not supported."';
const unreadError = `{"format_version":3,${unread}}`;
const unreadTerminal = `{"kind":"terminal",${meta},"body":{"kind":"error",${unread}}}\n`;

describe('another version', () => {
  it.each<[string, string[], number]>([
    ['the header of a stream', [other(header), row, clean(1)], 0],
    ['the terminal of a stream', [header, row, other(clean(1))], 1],
    ['a lone terminal', [other(failed)], 0],
    ['a response', [other(response)], 0],
    ['an error document', [other(refused)], 0],
    ['a document with a kind of its own', [other(`{${meta},"kind":"new"}`)], 0],
  ])('in %s ends the run as an answer that cannot be read', async (_, parts, rows) => {
    for (const status of [200, 400]) {
      const { asked, posted, end } = await run(parts, status);
      expect(end).toEqual({ kind: 'version-mismatch', source: 'answer', status });
      expect(batches(posted).flatMap((batch) => batch.rows)).toHaveLength(rows);
      expect(asked).toHaveBeenCalledTimes(1);
    }
  });

  it("is told as the server's refusal of ours when its error document says so", async () => {
    const { asked, end } = await run([unreadError], 400);
    expect(end).toEqual({ kind: 'version-mismatch', source: 'refusal', status: 400 });
    expect(asked).toHaveBeenCalledTimes(1);
  });

  it.each<[string, string[], boolean, number]>([
    ['alone', [unreadTerminal], true, 0],
    ['after rows', [header, row, unreadTerminal], false, 1],
  ])('keeps what a terminal that refuses ours says, %s', async (_, parts, lone, delivered) => {
    const { end } = await run(parts, 400);
    expect(end).toEqual({
      kind: 'version-mismatch',
      source: 'terminal',
      status: 400,
      end: {
        handle: HANDLE,
        effectiveDeadline: null,
        body: {
          kind: 'error',
          code: 'UNSUPPORTED_VERSION',
          message: 'The wire format version is not supported.',
        },
        delivered,
        lone,
      },
    });
  });

  // What follows another version may be right in it, so it is not judged by ours.
  const foreign: [string, string[]][] = [
    ['an answer', [`${other(response)}\n`]],
    ['a terminal', [header, row, other(clean(1))]],
  ];
  it.each(foreign)('settles %s of another version whatever follows it', async (_, parts) => {
    const mismatch = { kind: 'version-mismatch', source: 'answer', status: 200 };
    const more = parts.join('') + row;
    for (const pieces of [[more], [parts.join(''), row]]) {
      expect((await run(pieces)).end).toEqual(mismatch);
    }
    // And when the connection is cut behind it.
    const left = [new TextEncoder().encode(parts.join(''))];
    const cut = new ReadableStream<Uint8Array>({
      pull(stream) {
        const piece = left.shift();
        if (piece) stream.enqueue(piece);
        else stream.error(new TypeError('network'));
      },
    });
    vi.stubGlobal('fetch', async () => new Response(cut));
    const posted: FromWorker[] = [];
    const start = { type: 'start', runId: 7, queryHandle: HANDLE, body: '' } as const;
    await execute(start, new AbortController().signal, (message) => posted.push(message));
    expect(ending(posted)).toEqual(mismatch);
  });

  it.each<[string, string[]]>([
    ['without a version', [response.replace('"format_version":3,', '')]],
    ['with its version twice', [`{"format_version":4,${other(response).slice(1)}`]],
    ['with a version that is no integer', [response.replace(':3', ':4.0')]],
    ['with a version that is a string', [response.replace(':3', ':"4"')]],
    ['with a new kind and our version', [`{${meta},"kind":"new"}`]],
    ['broken, whatever it says of its version', [other(response).slice(0, -1)]],
    ["with more after the server's refusal of ours", [`${unreadError}\n`, response]],
    ['with a row after that refusal as a terminal', [header, unreadTerminal, row]],
  ])('takes a body %s for malformed, not for another version', async (_, parts) => {
    expect((await run(parts)).end).toEqual({ kind: 'failure', failure: 'malformed', status: 200 });
  });
});

/** A document padded with the space JSON allows, to this many bytes, newline included. */
function sized(document: string, length: number): string {
  const end = document.endsWith('\n') ? '}\n' : '}';
  const short = length - new TextEncoder().encode(document).length;
  return document.slice(0, -end.length) + ' '.repeat(short) + end;
}

const pieces = (text: string, each = 1 << 16) => {
  const bytes = new TextEncoder().encode(text);
  return Array.from({ length: Math.ceil(bytes.length / each) }, (_, at) =>
    bytes.subarray(at * each, (at + 1) * each),
  );
};

const batches = (posted: FromWorker[]) =>
  posted.flatMap((message) => (message.type === 'rows' ? [message] : []));

/** What the page is left with: the same for every split, unlike the number of batches. */
async function received(parts: Uint8Array[]) {
  const { posted, end } = await run(parts);
  const head = posted.filter((message) => message.type === 'header');
  return { head, rows: batches(posted).flatMap((batch) => batch.rows), end };
}

describe('receiving', () => {
  const text = 'é€😀 \\n \\u00e9 \\"';
  const quoting = `{"kind":"row","values":["${text}"]}\n`;
  const broken = { kind: 'failure', failure: 'malformed', status: 200 };

  /** A clean end that says of as many rows as have come. */
  const stream = (rows: number) => ({
    kind: 'stream',
    status: 200,
    end: { delivered: rows, body: { kind: 'clean', rowsReturned: BigInt(rows) } },
  });

  it.each<[string, string | Uint8Array, object, number]>([
    ['a stream', `${header}${quoting}${row}${clean(2)}`, stream(2), 2],
    [
      'lines that end in \\r\\n',
      `${header}${row}${clean(1)}`.replaceAll('\n', '\r\n'),
      stream(1),
      1,
    ],
    ['a blank line', `${header}${row}\n${clean(1)}`, broken, 1],
    ['a NUL', `${header}${row}\u0000\n${clean(1)}`, broken, 1],
    ['a byte order mark', `\ufeff${header}${clean(0)}`, broken, 0],
    ['bytes that are not UTF-8', notUtf8, broken, 0],
    ['bytes after the last newline', `${header}${row}${clean(1)} `, broken, 1],
    ['an unended last record', `${header}${row}${clean(1).trimEnd()}`, broken, 1],
    ['a blank line after a response', `${response}\n\n`, broken, 0],
    ['nothing', '', broken, 0],
  ])('has one result for %s, however it is cut', async (_, body, end, rows) => {
    const bytes = typeof body === 'string' ? new TextEncoder().encode(body) : body;
    const whole = await received([bytes]);
    expect(whole.end).toMatchObject(end);
    expect(whole.rows).toHaveLength(rows);
    for (let at = 0; at <= bytes.length; at++) {
      expect(await received([bytes.subarray(0, at), bytes.subarray(at)])).toEqual(whole);
    }
    expect(await received(Array.from(bytes, (byte) => Uint8Array.of(byte)))).toEqual(whole);
  });

  const committed = response;
  const syntax = { code: 'SYNTAX_ERROR', message: 'The statement is not valid.' };
  const answered = { kind: 'response', status: 200, response: { body: { kind: 'committed' } } };
  const refusal = { kind: 'refused', status: 200, error: syntax };
  const alone = {
    kind: 'terminal',
    status: 200,
    end: { lone: true, delivered: 0, body: { kind: 'error', ...syntax } },
  };
  /** The columns of each header that is posted, and the rows. */
  type Given = [string[][], unknown[]];
  const nothing: Given = [[], []];
  const empty: Given = [[['é']], []];
  const one: Given = [[['é']], [[{ type: 'int', value: 1 }]]];
  it.each<[string, string, string, number, object, Given]>([
    ['a row', header, row, MAX_RECORD, stream(1), one],
    ['a header', '', header, MAX_RECORD, stream(0), empty],
    ['the terminal of a stream', header, clean(0), MAX_RECORD, stream(0), empty],
    ['a response', '', committed, MAX_ANSWER, answered, nothing],
    ['a response and its newline', '', `${committed}\n`, MAX_ANSWER, answered, nothing],
    ['an error document', '', refused, MAX_ANSWER, refusal, nothing],
    ['a lone terminal', '', failed, MAX_ANSWER, alone, nothing],
  ])(
    'takes %s of its bound and not a byte more',
    async (name, before, document, bound, end, given) => {
      const after = name === 'a row' ? clean(1) : name === 'a header' ? clean(0) : '';
      const at = await run(pieces(before + sized(document, bound) + after));
      expect(at.end).toMatchObject(end);
      const columns = at.posted.flatMap((message) =>
        message.type === 'header' ? [message.columns] : [],
      );
      expect([columns, batches(at.posted).flatMap((batch) => batch.rows)]).toEqual(given);
      const over = await run(pieces(before + sized(document, bound + 1) + after));
      expect(over.end).toEqual({ kind: 'failure', failure: 'too-large', status: 200 });
    },
  );

  it('takes a write answer over the bound of a record', async () => {
    const value = `"${'x'.repeat(900 * 1024)}"`;
    const body = `{"kind":"write","columns":["a","b"],"rows":[[${value},${value}]],"stats":{"rows_returned":1}}`;
    const answer = `{${meta},"body":${body}}\n`;
    expect(answer.length).toBeGreaterThan(MAX_RECORD);
    const { end } = await run(pieces(answer));
    // Both values, whole.
    expect(end).toMatchObject({ kind: 'response', response: { body: { kind: 'write' } } });
    const { rows } = (end as { response: { body: { rows: string[][] } } }).response.body;
    expect(rows.map((each) => each.map((cell) => cell.length))).toEqual([[921_600, 921_600]]);
    // A cell has a bound of its own, the one of a record.
    const wide = answer.replace(value, `"${'x'.repeat(MAX_RECORD)}"`);
    expect((await run(pieces(wide))).end).toMatchObject({ failure: 'too-large' });
  });

  it.each<[string, string, number, string]>([
    ['its first line', '', MAX_ANSWER, 'too-large'],
    ['a record', header, MAX_RECORD, 'too-large'],
    ['what follows an answer', `${response}\n`, 0, 'malformed'],
    ['what follows a terminal', header + clean(0), 0, 'malformed'],
  ])('stops reading when %s does not end', async (_, before, bound, failure) => {
    let pulled = 0;
    const size = 1 << 16;
    const body = new ReadableStream({
      start: (stream) => stream.enqueue(new TextEncoder().encode(before)),
      pull: (stream) => {
        pulled++;
        // The end is far off: only the bound can stop the run before the test gives up.
        if (pulled > 1000) stream.close();
        else stream.enqueue(new Uint8Array(size).fill(32));
      },
    });
    vi.stubGlobal('fetch', async () => new Response(body));
    const posted: FromWorker[] = [];
    const start = { type: 'start', runId: 1, queryHandle: HANDLE, body: '' } as const;
    await execute(start, new AbortController().signal, (message) => posted.push(message));
    expect(ending(posted)).toMatchObject({ failure });
    expect(pulled).toBeLessThanOrEqual(bound / size + 3);
  });

  // Each of these rows is an eighth of a megabyte, so four of them fill a batch.
  const wide = sized(row, BATCH / 4);

  it.each<[number, number[]]>([
    [1, [1]],
    [4, [4]],
    [10, [4, 4, 2]],
  ])('posts %i rows of one piece in batches, none empty', async (count, sizes) => {
    const whole = new TextEncoder().encode(header + wide.repeat(count) + clean(count));
    const { posted, end } = await run([whole]);
    expect(batches(posted).map((batch) => batch.rows.length)).toEqual(sizes);
    expect(batches(posted).flatMap((batch) => batch.bytes)).toEqual(Array(count).fill(BATCH / 4));
    expect(end).toMatchObject({ kind: 'stream', end: { delivered: count } });
  });

  it('passes on a row as large as a record', async () => {
    const { posted } = await run(pieces(header + sized(row, MAX_RECORD) + clean(1)));
    expect(batches(posted).map((batch) => batch.bytes)).toEqual([[MAX_RECORD]]);
  });

  it('passes on the rows before a failure in the same piece', async () => {
    const { posted, end } = await run([`${header}${row}${row}nonsense\n`]);
    expect(batches(posted).map((batch) => batch.rows.length)).toEqual([2]);
    expect(end).toEqual(broken);
  });

  it('does not hold a row back until more has come', async () => {
    let stream: ReadableStreamDefaultController<Uint8Array> | undefined;
    const body = new ReadableStream<Uint8Array>({
      start: (given) => {
        stream = given;
      },
    });
    vi.stubGlobal('fetch', async () => new Response(body));
    const posted: FromWorker[] = [];
    const start = { type: 'start', runId: 1, queryHandle: HANDLE, body: '' } as const;
    const ran = execute(start, new AbortController().signal, (message) => posted.push(message));
    stream?.enqueue(new TextEncoder().encode(header + row));
    await vi.waitFor(() => expect(batches(posted)).toHaveLength(1), { timeout: 60_000 });
    stream?.enqueue(new TextEncoder().encode(clean(1)));
    stream?.close();
    await ran;
  });

  it('stops in the middle of a piece when it is aborted', async () => {
    const controller = new AbortController();
    vi.stubGlobal('fetch', async () => new Response(header + wide.repeat(12) + clean(12)));
    const posted: FromWorker[] = [];
    const start = { type: 'start', runId: 1, queryHandle: HANDLE, body: '' } as const;
    await execute(start, controller.signal, (message) => {
      posted.push(message);
      // As a message to a worker does, the abort comes in a turn of its own.
      if (message.type === 'rows') setTimeout(() => controller.abort());
    });
    expect(batches(posted)).toHaveLength(1);
    expect(ending(posted)).toMatchObject({ kind: 'failure', failure: 'aborted' });
  });
});

describe('the release of a run', () => {
  const start = { type: 'start', runId: 7, queryHandle: HANDLE, body: '' } as const;
  /** A turn, in which whatever a run could post without more input is posted. */
  const turn = () => new Promise((done) => setTimeout(done));

  it('waits for a fetch that has not settled, also when the run is aborted', async () => {
    let settle: ((error: Error) => void) | undefined;
    vi.stubGlobal('fetch', () => new Promise((_, reject) => (settle = reject)));
    const controller = new AbortController();
    const posted: FromWorker[] = [];
    const ran = execute(start, controller.signal, (message) => posted.push(message));
    controller.abort();
    await turn();
    expect(types(posted)).toEqual([]);
    settle?.(new Error('gone'));
    await ran;
    expect(types(posted)).toEqual(['end', 'released']);
  });

  it.each<[string, (stream: ReadableStreamDefaultController<Uint8Array>) => void, object]>([
    ['the body ends', (stream) => stream.close(), { kind: 'stream', end: { delivered: 0 } }],
    [
      'the read fails',
      (stream) => stream.error(new TypeError('network')),
      { kind: 'failure', failure: 'network' },
    ],
  ])('after a terminal waits until %s', async (_, settle, end) => {
    let stream!: ReadableStreamDefaultController<Uint8Array>;
    const body = new ReadableStream<Uint8Array>({
      start: (given) => {
        stream = given;
      },
    });
    vi.stubGlobal('fetch', async () => new Response(body));
    const posted: FromWorker[] = [];
    const ran = execute(start, new AbortController().signal, (message) => posted.push(message));
    stream.enqueue(new TextEncoder().encode(header + clean(0)));
    await turn();
    // The terminal is decoded and the end of the body has not come.
    expect(types(posted)).toEqual(['response', 'header']);
    settle(stream);
    await ran;
    expect(types(posted)).toEqual(['response', 'header', 'end', 'released']);
    expect(ending(posted)).toMatchObject(end);
  });

  it('waits for a read of the body that has not settled', async () => {
    let stream: ReadableStreamDefaultController<Uint8Array> | undefined;
    const body = new ReadableStream<Uint8Array>({
      start: (given) => {
        stream = given;
      },
    });
    vi.stubGlobal('fetch', async () => new Response(body));
    const controller = new AbortController();
    const posted: FromWorker[] = [];
    const ran = execute(start, controller.signal, (message) => posted.push(message));
    stream?.enqueue(new TextEncoder().encode(header));
    await turn();
    controller.abort();
    await turn();
    expect(types(posted)).toEqual(['response', 'header']);
    stream?.error(new TypeError('aborted'));
    await ran;
    expect(types(posted)).toEqual(['response', 'header', 'end', 'released']);
  });
});
