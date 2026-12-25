import { decodeTerminal, ERROR_CODES, TERMINAL_REASONS } from '@grax/wire';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
// Here and not beside the client's tests: the corpus is read by the guarded reader of the decoders'
// own fixture tests, and no test of a package may import from another package's folder.
import { createClient, type WorkerPort } from '../../../packages/client/src/client.ts';
import { execute } from '../../../packages/client/src/execute.ts';
import { classify } from '../../../packages/client/src/outcome.ts';
import { corpusFiles, textOf } from '../../../packages/wire/test/fixtures/corpus.ts';

/** The handle that the fixtures of an answer name, and the bytes it spells. */
const HANDLE = 'ABEiM0RVZneImaq7zN3u_w';
const BYTES = Array.from({ length: 16 }, (_, at) => at * 0x11);
const TEXT = 'the statement was refused or may already have run';

beforeEach(() => {
  vi.spyOn(crypto, 'getRandomValues').mockImplementation((array) => {
    (array as Uint8Array).set(BYTES);
    return array;
  });
});
/** The clients of a case, closed after it however it ended, a timeout too. */
const made: ReturnType<typeof createClient>[] = [];

afterEach(() => {
  for (const client of made.splice(0)) client.close();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

type Mode = 'read' | 'write';

/** How the page's side tells a run that the worker's own run answers with these bytes. */
async function ran(mode: Mode, answer: string) {
  const controller = new AbortController();
  let ended = false;
  /** As a `Worker` delivers: on a later turn, and nothing once it is terminated. */
  const later = (deliver: () => void) =>
    void setTimeout(() => {
      if (!ended) deliver();
    });
  let handle: string | undefined;
  let begin: (run: Promise<void>) => void = () => {};
  /** The worker's run, from the start: what it rejects with is taken up where it is awaited. */
  const execution = new Promise<void>((done) => {
    begin = done;
  });
  /** What the worker's run posted, by its type. */
  const posted: string[] = [];
  const port: WorkerPort = {
    postMessage(message) {
      later(() => {
        if (message.type === 'abort') controller.abort();
        if (message.type !== 'start') return;
        handle = message.queryHandle;
        begin(
          execute(message, controller.signal, (data) => {
            posted.push(data.type);
            later(() => port.onmessage?.({ data }));
          }),
        );
      });
    },
    terminate() {
      ended = true;
      controller.abort();
    },
    onmessage: null,
    onerror: null,
    onmessageerror: null,
  };
  vi.stubGlobal('fetch', async () => new Response(answer));
  const client = createClient(() => port);
  made.push(client);
  const sink = { header() {}, rows() {} };
  const run = client.start({ statement: 'RETURN 1', mode }, sink);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, failed) => {
    timer = setTimeout(failed, 5_000, new Error('the run did not end and release in time'));
  });
  // Together and at once: a failure of one is told without a wait for the others.
  const all = Promise.all([execution, run.done, run.released]);
  const [, end] = await Promise.race([all, late]).finally(() => clearTimeout(timer));
  const { kind, state, text } = end;
  // A client that shuts down releases its runs too, and terminates the port to do so.
  expect(ended).toBe(false);
  expect(handle).toBe(HANDLE);
  expect([posted.indexOf('released'), posted.at(-1)]).toEqual([posted.length - 1, 'released']);
  client.close();
  return { kind, state, ...(text && { text }) };
}

// Everything expected is written out here and not read from the client's table.
/** `failed` in both modes. */
const FAILED = `not_permitted storage_unavailable syntax_error unsupported_statement unsupported_version undefined_variable
  unknown_function invalid_query unknown_parameter type_error ddl_requires_auto_commit
  request_too_large write_too_large arithmetic_overflow node_not_found edge_not_found
  missing_endpoint node_has_edges index_encoding_error index_already_exists index_not_found`;
/** `failed` when reading, else `unknown`. */
const UNKNOWN = `outcome_unknown invalid_argument busy io_error corruption internal_error codec_error
  resource_limit capacity_error response_buffer_overflow database_busy scheduler_already_running
  scheduler_panicked scheduler_stopped already_serving invalid_configuration unsupported_file
  migration_required index_job_not_found`;
const names = (list: string) => list.split(/\s+/);

/** An error document: its name, and its state when reading and when writing. */
const ERRORS: [string, string, string][] = [
  ...names(FAILED).map((name): [string, string, string] => [name, 'failed', 'failed']),
  ['cancelled', 'stopped', 'stopped'],
  ['deadline_exceeded', 'deadline', 'deadline'],
  ...names(UNKNOWN).map((name): [string, string, string] => [name, 'failed', 'unknown']),
];
/** A reason: its state after a header, then alone when reading and when writing. */
const REASONS: [string, string, string, string][] = [
  ['deadline', 'deadline', 'deadline', 'deadline'],
  ['cancelled', 'stopped', 'stopped', 'stopped'],
  ['administrative_termination', 'stopped', 'stopped', 'stopped'],
  ['disconnect', 'failed', 'failed', 'unknown'],
  ['commit_critical', 'failed', 'failed', 'unknown'],
];
/** Streams of their own: the same state in both modes. */
const STREAMS: [string, string][] = [
  ...REASONS.map(([reason, headed]): [string, string] => [`stream_reason_${reason}`, headed]),
  ['stream_mid_stream_error', 'failed'],
  ['stream_clean', 'complete'],
  ['stream_empty_rows', 'complete'],
];
/** A clean end without a header is no answer, and the client refuses it. */
const LEFT_OUT = ['control/terminal_clean.json'];
/** The second document of a code, so it has no row of its own. */
const WITH_PLAN = 'error/deadline_exceeded_with_partial_plan.json';

/**
 * The server's envelope as the one record of a stream, which is how it ends a run that got no
 * header. No row can have been returned then.
 */
function lone(path: string) {
  let edits = 0;
  const edit = (text: string, from: RegExp, to: string) =>
    text.replace(from, () => {
      edits++;
      return to;
    });
  const rows = /"rows_returned":1\b/g;
  const named = edit(textOf(path), /^\{/g, '{"kind":"terminal",');
  const record = edit(named, rows, '"rows_returned":0');
  // A reason counts rows and an error does not.
  expect(edits).toBe(path.includes('reason') ? 2 : 1);
  return `${record}\n`;
}

it('has a case for every fixture of an end, and every code and reason of the wire', () => {
  const found = corpusFiles().filter((path) =>
    /^(error\/|control\/(stream|terminal)_).*\.(json|ndjson)$/.test(path),
  );
  const tabled = [
    ...ERRORS.map(([name]) => `error/${name}.json`),
    ...STREAMS.map(([name]) => `control/${name}.ndjson`),
    ...REASONS.map(([reason]) => `control/terminal_reason_${reason}.json`),
    'control/terminal_error.json',
    WITH_PLAN,
    ...LEFT_OUT,
  ];
  expect(tabled.sort()).toEqual(found.sort());
  const lower = (list: readonly string[]) => list.map((name) => name.toLowerCase()).sort();
  expect(ERRORS.map(([name]) => name).sort()).toEqual(lower(ERROR_CODES));
  expect(REASONS.map(([reason]) => reason).sort()).toEqual(lower(TERMINAL_REASONS));
  expect([names(FAILED).length, names(UNKNOWN).length, ERRORS.length]).toEqual([21, 19, 42]);
});

it.each(ERRORS)('tells the error %s as %s when reading, %s when writing', async (name, ...want) => {
  const answer = textOf(`error/${name}.json`);
  // The server's word that it does not read our version is told as a mismatch.
  const kind = name === 'unsupported_version' ? 'version-mismatch' : 'refused';
  const text = name === 'invalid_argument' ? { text: TEXT } : {};
  expect(await ran('read', answer)).toStrictEqual({ kind, state: want[0] });
  expect(await ran('write', answer)).toStrictEqual({ kind, state: want[1], ...text });
});

it('tells a deadline that carries a partial plan as any deadline', async () => {
  for (const mode of ['read', 'write'] as const) {
    expect(await ran(mode, textOf(WITH_PLAN))).toStrictEqual({
      kind: 'refused',
      state: 'deadline',
    });
  }
});

it.each(STREAMS)('tells %s as %s in both modes', async (name, state) => {
  const answer = textOf(`control/${name}.ndjson`);
  for (const mode of ['read', 'write'] as const) {
    expect(await ran(mode, answer)).toStrictEqual({ kind: 'stream', state });
  }
});

it.each(REASONS)('tells the lone reason %s', async (reason, _, read, write) => {
  const path = `control/terminal_reason_${reason}.json`;
  const terminal = { ...decodeTerminal(textOf(path)), delivered: 0, lone: true };
  const end = { kind: 'terminal', status: 200, end: terminal } as const;
  expect([classify('read', end), classify('write', end)]).toStrictEqual([
    { state: read },
    { state: write },
  ]);
  expect(await ran('read', lone(path))).toStrictEqual({ kind: 'terminal', state: read });
  expect(await ran('write', lone(path))).toStrictEqual({ kind: 'terminal', state: write });
});

it('tells the lone error as failed when reading, unknown when writing', async () => {
  const answer = lone('control/terminal_error.json');
  expect(await ran('read', answer)).toStrictEqual({ kind: 'terminal', state: 'failed' });
  expect(await ran('write', answer)).toStrictEqual({ kind: 'terminal', state: 'unknown' });
});
