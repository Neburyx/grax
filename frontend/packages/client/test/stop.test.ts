import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { FromWorker, RunEnd } from '../src/protocol.ts';
import { closeClients } from './clients.ts';
import {
  type Answer,
  ack,
  answers,
  byHand,
  clean,
  connected,
  error,
  fakeClock,
  HANDLE,
  header,
  INVALID,
  meta,
  OTHER,
  overRows,
  type Page,
  row,
  run,
  serve,
  unanswered,
} from './harness.ts';

const abandoned: { controller: AbortController; over: () => boolean }[] = [];
let clock: ReturnType<typeof fakeClock>;
beforeEach(() => {
  clock = fakeClock();
});
afterEach(async () => {
  try {
    const left = abandoned.splice(0);
    for (const { controller } of left) controller.abort();
    closeClients();
    // Far short of any timer of a run: one that was left behind is still there to be counted.
    await pass(10);
    expect([left.every(({ over }) => over()), vi.getTimerCount()]).toEqual([true, 0]);
  } finally {
    vi.restoreAllMocks();
    // The stub first: the real timers would else put the fake clock back.
    vi.unstubAllGlobals();
    vi.useRealTimers();
  }
});

/** An answer fed by hand, which its request's abort breaks off as native fetch does. */
function fed(first = '') {
  let stream!: ReadableStreamDefaultController<Uint8Array>;
  let over = false;
  const answer: Answer = async (signal) => {
    signal.throwIfAborted();
    return new Response(
      new ReadableStream<Uint8Array>({
        start(made) {
          stream = made;
          if (first) made.enqueue(new TextEncoder().encode(first));
          signal.addEventListener('abort', () => {
            over = true;
            made.error(new DOMException('', 'AbortError'));
          });
        },
      }),
    );
  };
  return {
    answer,
    send: (text: string) => stream.enqueue(new TextEncoder().encode(text)),
    /** A body that is over already has no end left to give. */
    close: () => {
      if (!over) stream.close();
      over = true;
    },
    breakOff: () => {
      over = true;
      stream.error(new TypeError('cut off'));
    },
  };
}

/** Lets this much time pass, and everything that needs no more of it happen. */
const pass = (ms = 0) => vi.advanceTimersByTimeAsync(ms);

/** A run of the worker's own, whose request is out. */
async function running(
  statement: string | Answer,
  cancel?: Answer,
  also?: (message: FromWorker) => void,
  deadlineMs?: number,
) {
  const calls = serve(statement, cancel);
  const controller = new AbortController();
  const made = run(controller.signal, also, deadlineMs);
  let over = false;
  abandoned.push({ controller, over: () => over });
  void made.ran.then(() => {
    over = true;
  });
  await pass();
  const ends = () => made.of('end').map((each) => (each as { end: RunEnd }).end);
  const cancels = () => calls.filter(([url]) => url === '/query/cancel');
  return {
    ...made,
    calls,
    controller,
    ends,
    cancels,
    over: () => over,
    statementAborted: () => calls[0]?.[1].signal.aborted,
    stopNow: () => made.stop(clock.now()),
  };
}

const stopped = { kind: 'failure', failure: 'stopped', status: 200 };

const committed = `{${meta},"body":{"kind":"committed"}}\n`;

describe('the wait after Stop', () => {
  it('ends the statement as stopped 2,000 ms after it was asked, mid-body', async () => {
    const body = fed();
    let armed = 0;
    const made = await running(body.answer, (signal) => {
      armed = vi.getTimerCount();
      return answers(ack)(signal);
    });
    body.send(header + row);
    await pass();
    made.stopNow();
    // The wait is armed by the time the cancel goes out.
    expect([made.cancels().length, armed, made.statementAborted()]).toEqual([1, 1, false]);
    await pass(1_000);
    // Asking again moves nothing.
    made.stopNow();
    body.send(row);
    await pass(999);
    expect([made.ends(), made.statementAborted()]).toEqual([[], false]);
    await pass(1);
    expect([made.ends(), made.statementAborted(), made.over()]).toStrictEqual([
      [stopped],
      true,
      true,
    ]);
    expect([made.of('rows').length, made.cancels().length]).toEqual([2, 1]);
  });

  it.each([
    ['500 ms ago', -500, 1_500, 0],
    ['half a millisecond ago', -0.5, 2_000, 0],
    // Heard at a fraction of a millisecond, where the sum and the difference come out over 2,000.
    ['10 s ahead of this clock', 10_000, 2_000, 100.3],
  ])('is reckoned from when it was asked, %s', async (_, off, wait, fraction) => {
    const made = await running(unanswered);
    clock.jump(fraction);
    made.stop(clock.now() + off);
    await pass(wait - 1);
    expect(made.ends()).toEqual([]);
    await pass(1);
    expect(made.ends()).toMatchObject([{ failure: 'stopped' }]);
  });

  it('that is past already ends the statement first, and then asks for the cancel', async () => {
    const made = await running(unanswered, unanswered);
    made.stop(clock.now() - 2_500);
    expect(made.calls.statementAborted).toEqual([true]);
    expect(made.cancels()[0]?.[1].signal.aborted).toBe(false);
    await pass();
    expect([made.ends().length, made.over()]).toEqual([1, false]);
    await pass(1_000);
    expect([made.cancels()[0]?.[1].signal.aborted, made.over()]).toEqual([true, true]);
  });

  it.each<[string, (body: ReturnType<typeof fed>) => void, number]>([
    ['part of a record', (body) => body.send('{"kind":'), 0],
    ['the end of the body', (body) => body.close(), 0],
    ['an error', (body) => body.breakOff(), 0],
    ['a row, asked by a clock that is ahead', (body) => body.send(row), 10_000],
  ])('is over, though its timer is late, when %s comes after it', async (_, come, ahead) => {
    const body = fed();
    const made = await running(body.answer);
    body.send(header);
    await pass();
    made.stop(clock.now() + ahead);
    clock.jump(2_000);
    come(body);
    await pass();
    expect([made.ends(), made.of('rows'), made.over()]).toStrictEqual([[stopped], [], true]);
  });

  it.each<[string, () => Response | Error]>([
    ['headers', () => new Response(header + clean)],
    ['the failure of the fetch', () => new TypeError('network')],
  ])('is over, though its timer is late, when %s come after it', async (_, end) => {
    const held = byHand();
    const made = await running(held.answer);
    made.stopNow();
    clock.jump(2_000);
    held.settle(end());
    await pass();
    expect(made.ends()).toStrictEqual([{ ...stopped, status: null }]);
  });

  /** A row that fills a batch by itself. */
  const wide = `{"kind":"row","values":["${'x'.repeat(600_000)}"]}\n`;

  // Neither body has ended: it is over without anything more coming.
  it.each([
    ['the header alone', 'header', ''],
    ['the header, a row behind it', 'header', row],
    ['a short batch', 'rows', row],
    ['a full batch', 'rows', wide],
  ])('takes and reads nothing more once posting %s has outlasted it', async (_, posted, first) => {
    const body = fed();
    const made = await running(body.answer, undefined, (message) => {
      if (message.type === posted) clock.jump(2_000);
    });
    made.stopNow();
    body.send(header + first);
    await pass();
    expect(made.ends()).toStrictEqual([stopped]);
    expect(made.of('rows')).toHaveLength(posted === 'rows' ? 1 : 0);
  });

  it.each<[string, string, string]>([
    ['the row that would cut', overRows.slice(0, -row.length), row],
    ['a whole answer with no newline', '', `{${meta},"body":{"kind":"committed"}}`],
    ['a row that does not parse', header, 'nonsense\n'],
  ])('is over when decoding %s outlasts it', async (_, before, last) => {
    const body = fed();
    const made = await running(body.answer);
    made.stopNow();
    body.send(before);
    await pass();
    const { decode } = TextDecoder.prototype;
    vi.spyOn(TextDecoder.prototype, 'decode').mockImplementationOnce(function (
      this: TextDecoder,
      ...given
    ) {
      clock.jump(2_000);
      return decode.apply(this, given);
    });
    body.send(last);
    body.close();
    await pass();
    expect(made.ends()).toStrictEqual([stopped]);
  });

  it.each<[string, string, object]>([
    ['a cut', overRows, { kind: 'cut' }],
    ['a failure', `${header}${row}nonsense\n`, { failure: 'malformed' }],
  ])(
    'keeps %s that was found in time, however long its rows take to post',
    async (_, text, end) => {
      const body = fed();
      const made = await running(body.answer, undefined, (message) => {
        if (message.type === 'rows') clock.jump(2_000);
      });
      made.stopNow();
      body.send(text);
      await pass();
      expect(made.ends()).toMatchObject([end]);
    },
  );

  const terminal = (body: string) => `{"kind":"terminal",${meta},"body":${body}}\n`;
  const rowless = '"stats":{"rows_returned":0}';
  const answered: [string, string, object][] = [
    ['a clean stream', header + clean, { kind: 'stream' }],
    [
      'a cancelled terminal',
      terminal(`{"kind":"reason","reason":"cancelled",${rowless}}`),
      { kind: 'terminal', end: { body: { reason: 'cancelled' } } },
    ],
    [
      'a failed terminal',
      terminal('{"kind":"error","code":"SYNTAX_ERROR","message":"The statement is not valid."}'),
      { kind: 'terminal', end: { body: { code: 'SYNTAX_ERROR' } } },
    ],
    ['a committed write', committed, { kind: 'response' }],
  ];
  const unfit: [string, string, object][] = [
    ['rows that the terminal does not count', header + row + clean, { failure: 'malformed' }],
    ['a stream with no terminal', header, { failure: 'malformed' }],
    ['a document cut short', '{"format_version":3,', { failure: 'malformed' }],
  ];

  it.each([...answered, ...unfit])(
    'leaves what ends before it as it is: %s',
    async (_, text, end) => {
      const body = fed();
      const made = await running(body.answer);
      made.stopNow();
      body.send(text);
      await pass(1_999);
      body.close();
      await pass();
      // At once: a timer left armed would be gone a moment later.
      expect(vi.getTimerCount()).toBe(0);
      expect(made.ends()).toMatchObject([end]);
      expect([made.ends().length, made.over()]).toEqual([1, true]);
    },
  );

  /** What comes late is the end of input alone, or bytes that would have failed the answer. */
  const late: [string, string, string?][] = [
    ...[...answered, ...unfit].map(([name, text]): [string, string] => [name, text]),
    ['a row after the terminal', header + clean, row],
    ['rows past the limit', header, overRows.slice(header.length)],
  ];

  it.each(late)('takes nothing that comes after it: %s', async (_, text, more) => {
    const body = fed();
    const made = await running(body.answer);
    made.stopNow();
    body.send(text);
    await pass(1_999);
    // Past by the clock alone: it is what comes next that finds it so.
    clock.jump(1);
    if (more) body.send(more);
    body.close();
    await pass();
    expect([made.ends(), made.over()]).toStrictEqual([[stopped], true]);
  });

  it('gives way to the abort of the run, even with its timer late', async () => {
    const made = await running(fed().answer, unanswered);
    made.stopNow();
    clock.jump(2_000);
    made.controller.abort();
    await pass();
    expect(made.ends()).toStrictEqual([{ kind: 'failure', failure: 'aborted', status: 200 }]);
    expect([made.cancels()[0]?.[1].signal.aborted, made.over()]).toEqual([true, true]);
  });

  it('does nothing for a run that is aborted', async () => {
    const made = await running(fed().answer);
    made.controller.abort();
    made.stopNow();
    await pass();
    expect([made.cancels(), made.over()]).toEqual([[], true]);
  });
});

describe('the cancel that Stop sends', () => {
  it('is the only one when the answer is then cut', async () => {
    const body = fed();
    const made = await running(body.answer);
    made.stopNow();
    body.send(overRows);
    await pass();
    await pass(5_000);
    expect(made.ends()).toMatchObject([{ kind: 'cut' }]);
    expect([made.ends().length, made.cancels().length, made.over()]).toEqual([1, 1, true]);
  });

  it('is not sent again by a Stop that follows a cut', async () => {
    const made = await running(overRows, unanswered);
    made.stopNow();
    expect([made.cancels().length, made.ends()[0]?.kind]).toEqual([1, 'cut']);
    await pass(1_000);
    expect([made.cancels().length, made.over()]).toEqual([1, true]);
  });

  const refused = answers(error('INVALID_ARGUMENT', INVALID), 400);
  const cancels: [string, Answer, object][] = [
    ['never answered', unanswered, {}],
    ['acknowledged', answers(ack), {}],
    ['refused', refused, {}],
    ['in another version', answers(OTHER), { cancel: 'version-mismatch' }],
    ['rejected at once', () => Promise.reject(new TypeError('network')), {}],
    [
      'thrown out of fetch',
      () => {
        throw new TypeError('network');
      },
      {},
    ],
  ];

  /** What the statement had done when its cancel met its answer, or none. */
  const contexts: [string, Answer, Answer, number | null, object][] = [
    ['not yet registered, so the cancel is refused', unanswered, refused, null, {}],
    [
      'a write committed and its answer held back, refused',
      fed(committed).answer,
      refused,
      200,
      {},
    ],
    ['no connection for the cancel', unanswered, unanswered, null, {}],
    [
      'a clean answer decoded, its end of input withheld',
      fed(header + clean).answer,
      answers(ack),
      200,
      {},
    ],
    ...cancels.map(([name, cancel, told]): (typeof contexts)[number] => [
      `a statement that goes on, its cancel ${name}`,
      (signal) => fed().answer(signal),
      cancel,
      200,
      told,
    ]),
  ];

  it.each(contexts)(
    'leaves the verdict to the wait: %s',
    async (_, statement, cancel, status, told) => {
      const made = await running(statement, cancel);
      made.stopNow();
      await pass(1_999);
      expect([made.ends(), made.statementAborted(), made.cancels().length]).toEqual([[], false, 1]);
      await pass(1);
      expect(made.ends()).toStrictEqual([{ ...stopped, status }]);
      await pass(999);
      const unsettled = cancel === unanswered;
      expect(made.over()).toBe(!unsettled);
      await pass(1);
      expect(made.cancels()[0]?.[1].signal.aborted).toBe(unsettled);
      expect(made.posted.at(-1)).toStrictEqual({ type: 'released', runId: 1, ...told });
    },
  );

  it.each<[string, Answer]>([
    ['never answered', unanswered],
    ['refused', refused],
  ])('changes nothing of an answer that then comes, %s', async (_, cancel) => {
    const body = fed();
    const made = await running(body.answer, cancel);
    made.stopNow();
    body.send(header + clean);
    body.close();
    await pass();
    await pass(1_000);
    expect(made.ends()).toMatchObject([{ kind: 'stream' }]);
    expect(made.over()).toBe(true);
  });

  it('is bounded only once the statement is over, for 1,000 ms', async () => {
    const body = fed();
    const made = await running(body.answer, unanswered);
    made.stopNow();
    await pass(1_500);
    body.send(header + clean);
    body.close();
    await pass(999);
    expect([made.cancels()[0]?.[1].signal.aborted, made.over()]).toEqual([false, false]);
    await pass(1);
    expect([made.cancels()[0]?.[1].signal.aborted, made.over()]).toEqual([true, true]);
  });
});

describe('Stop, through the page and the worker', () => {
  /** A statement that has sent its header and one row, and goes on. */
  async function begun(page: Page = {}, cancel: Answer = unanswered) {
    const body = fed();
    let rows = 0;
    const made = await connected(cancel, {
      ...page,
      statement: body.answer,
      rows: (run) => {
        rows++;
        page.rows?.(run);
      },
    });
    body.send(header + row);
    await made.delivered();
    const stops = () => made.wire.filter((message) => message.type === 'stop');
    return { ...made, body, stops, batches: () => rows };
  }

  it.each([
    ['read', 'stopped'],
    ['write', 'unknown'],
  ] as const)('keeps the rows, and tells a %s as %s', async (mode, state) => {
    const made = await begun({ mode }, answers(ack));
    const asked = clock.now();
    made.run.stop();
    made.run.stop();
    // The worker is 500 ms late to hear of it, and the wait is no longer for that.
    clock.jump(500);
    await pass();
    made.body.send(row);
    await made.delivered();
    expect([made.batches(), made.stops()]).toStrictEqual([
      2,
      [{ type: 'stop', runId: 1, askedAt: asked }],
    ]);
    // 2,000 ms from the call: 500 by the jump and 10 by the delivery are gone.
    await pass(1_489);
    expect(made.calls[0]?.[1].signal.aborted).toBe(false);
    await pass(1);
    expect(made.calls[0]?.[1].signal.aborted).toBe(true);
    await made.delivered();
    expect(await made.run.done).toStrictEqual({ ...stopped, state });
    expect(made.seen).toStrictEqual({ released: {} });
  });

  it.each(['header', 'rows'] as const)('can be asked by the sink, in %s', async (at) => {
    const made = await begun({ [at]: (run: { stop(): void }) => run.stop() });
    expect(made.stops()).toHaveLength(1);
    await pass(2_000);
    expect(await made.run.done).toMatchObject({ failure: 'stopped' });
    await pass(1_000);
    expect(made.seen).toStrictEqual({ released: {} });
  });

  it('is nothing after `close()`', async () => {
    const made = await begun();
    made.run.close();
    made.run.stop();
    await made.delivered();
    expect(made.stops()).toEqual([]);
  });

  it('is nothing in a handler of `done`', async () => {
    const made = await connected(unanswered, {
      statement: error('INVALID_ARGUMENT', INVALID),
    });
    await made.run.done.then(() => made.run.stop());
    expect(made.wire.map((message) => message.type)).toEqual(['start']);
  });

  it('is ignored by a worker that has posted its end already', async () => {
    const made = await connected(unanswered, {
      statement: error('INVALID_ARGUMENT', INVALID),
      posted: (message, run) => {
        if (message.type === 'end') run.stop();
      },
    });
    expect(made.wire.map((message) => message.type)).toEqual(['start', 'stop']);
    expect(await made.run.done).toMatchObject({ kind: 'refused' });
    expect([made.calls.length, made.seen]).toStrictEqual([1, { released: {} }]);
  });

  type Begun = Awaited<ReturnType<typeof begun>>;
  /** Set by a case to have the sink throw, or the run closed as its end is posted. */
  type Flags = { full?: boolean; early?: boolean };
  /** What happens to a run after its Stop, while its cancel is still out; and what `done` says. */
  const after: [string, object, (made: Begun, flags: Flags) => unknown][] = [
    ['`close()`', { failure: 'aborted' }, (made) => made.run.close()],
    [
      'a sink that throws',
      { failure: 'sink' },
      (made, flags) => {
        flags.full = true;
        made.body.send(row);
      },
    ],
    ['`client.close()`', { failure: 'closed' }, (made) => made.client.close()],
    [
      'an answer, then `close()`',
      { kind: 'stream' },
      async (made) => {
        made.body.send(clean.replace(HANDLE, made.run.queryHandle).replace(':0}', ':1}'));
        made.body.close();
        await made.delivered();
        made.run.close();
      },
    ],
    [
      'the wait, then `close()`',
      { failure: 'stopped' },
      async (made) => {
        await pass(2_000);
        made.run.close();
      },
    ],
    [
      '`close()` before the page has the stopped end',
      { failure: 'aborted' },
      async (_, flags) => {
        flags.early = true;
        await pass(2_000);
      },
    ],
  ];

  it.each(after)('keeps its word after %s, which ends the cancel', async (_, done, act) => {
    const flags: Flags = {};
    const made = await begun({
      rows: () => {
        if (flags.full) throw new Error('full');
      },
      posted: (message, run) => {
        if (flags.early && message.type === 'end') run.close();
      },
    });
    made.run.stop();
    await made.delivered();
    expect(made.calls[1]?.[1].signal.aborted).toBe(false);
    await act(made, flags);
    await made.delivered();
    expect(await made.run.done).toMatchObject(done);
    expect(made.calls[1]?.[1].signal.aborted).toBe(true);
    expect(made.seen).toStrictEqual({ released: {} });
  });

  it('frees no place, and touches no other run', async () => {
    const made = await connected(unanswered, { statement: unanswered });
    const next = () => made.client.start({ statement: 'RETURN 1', mode: 'read' }, sink);
    const sink = { header: () => {}, rows: () => {} };
    const others = [next(), next()];
    made.run.stop();
    await made.delivered();
    expect(next).toThrow('too-many-runs');
    await pass(2_000);
    expect(await made.run.done).toMatchObject({ failure: 'stopped' });
    expect(next).toThrow('too-many-runs');
    const handles = made.calls.filter(([url]) => url === '/query/cancel');
    expect(handles.map(([, init]) => JSON.parse(init.body as string).handle)).toEqual([
      made.run.queryHandle,
    ]);
    await pass(1_000);
    expect(made.seen).toStrictEqual({ released: {} });
    const replacement = next();
    expect(next).toThrow('too-many-runs');
    // The statements of the others and of the new one are out, and nothing has settled them.
    let settled = 0;
    for (const run of [...others, replacement]) void run.done.then(() => settled++);
    await made.delivered();
    const statements = made.calls.filter(([url]) => url === '/query');
    expect(statements.map(([, init]) => init.signal.aborted)).toEqual([true, false, false, false]);
    expect(settled).toBe(0);
  });

  it('releases only when its cancel has answered, and says of its version', async () => {
    const held = byHand();
    const made = await begun({}, held.answer);
    made.run.stop();
    await pass(2_100);
    expect(await made.run.done).toMatchObject({ failure: 'stopped' });
    expect(made.seen).toEqual({});
    held.settle(new Response(OTHER));
    await made.delivered();
    expect(made.seen).toStrictEqual({ released: { cancel: 'version-mismatch' } });
  });
});

/** A statement sent with a deadline of 20 s is given up on at 25 s. */
describe('the drop', () => {
  const overdue = { kind: 'failure', failure: 'overdue', status: 200 };
  const dropped = (statement: string | Answer, cancel?: Answer, ms = 20_000) =>
    running(statement, cancel, undefined, ms);

  /** Its headers come 10 s after it was asked, which moves nothing. */
  const late: Answer = (signal) =>
    new Promise((done) => setTimeout(() => done(fed(header).answer(signal)), 10_000));

  it.each<[string, number, Answer, number | null, number]>([
    ['before any headers', 20_000, unanswered, null, 0],
    ['mid-body, with a row kept', 20_000, fed(header + row).answer, 200, 1],
    ['with headers that came late', 20_000, late, 200, 0],
    ['at a raised deadline', 40_000, fed(header + row).answer, 200, 1],
  ])('comes 5 s after the deadline, %s', async (_, ms, statement, status, batches) => {
    const made = await dropped(statement, undefined, ms);
    await pass(ms + 4_999);
    expect([made.ends(), made.statementAborted()]).toEqual([[], false]);
    await pass(1);
    expect([made.ends(), made.statementAborted(), made.over()]).toStrictEqual([
      [{ ...overdue, status }],
      true,
      true,
    ]);
    expect([made.of('rows').length, made.cancels(), vi.getTimerCount()]).toEqual([batches, [], 0]);
    expect(made.posted.at(-1)).toStrictEqual({ type: 'released', runId: 1 });
  });

  it('never comes for a statement sent with no deadline', async () => {
    const made = await running(fed(header).answer);
    expect(vi.getTimerCount()).toBe(0);
    await pass(400_000);
    expect([made.ends(), made.statementAborted()]).toEqual([[], false]);
  });

  /** `late`: the clock is past before it comes. `decode`: it passes as that is decoded. */
  type How = 'late' | 'decode';
  const document = `{${meta},"body":{"kind":"committed"}}`;
  it.each<[string, How, string, (body: ReturnType<typeof fed>) => void]>([
    ['part of a record', 'late', header, (body) => body.send('{"kind":')],
    ['the end of the body', 'late', header, (body) => body.close()],
    ['an error', 'late', header, (body) => body.breakOff()],
    ['a row', 'late', header, (body) => body.send(row)],
    ['a whole answer', 'decode', '', (body) => body.send(document)],
    ['a clean terminal', 'decode', header, (body) => body.send(clean)],
    ['the row that would cut', 'decode', overRows.slice(0, -row.length), (b) => b.send(row)],
    ['a row that does not parse', 'decode', header, (body) => body.send('nonsense\n')],
  ])('is not beaten, though its timer is late, by %s (%s)', async (_, how, first, come) => {
    const body = fed();
    const made = await dropped(body.answer);
    body.send(first);
    await pass();
    if (how === 'late') clock.jump(25_000);
    else {
      const { decode } = TextDecoder.prototype;
      vi.spyOn(TextDecoder.prototype, 'decode').mockImplementationOnce(function (
        this: TextDecoder,
        ...given
      ) {
        clock.jump(25_000);
        return decode.apply(this, given);
      });
    }
    come(body);
    // Where it was not broken off already, its end of input ends a document or a stream.
    body.close();
    await pass();
    expect([made.ends(), made.cancels(), made.over()]).toStrictEqual([[overdue], [], true]);
  });

  it.each<[string, () => Response | Error]>([
    ['headers', () => new Response(header + clean)],
    ['the failure of the fetch', () => new TypeError('network')],
  ])('is not beaten, though its timer is late, by %s', async (_, end) => {
    const held = byHand();
    const made = await dropped(held.answer);
    clock.jump(25_000);
    held.settle(end());
    await pass();
    expect(made.ends()).toStrictEqual([{ ...overdue, status: null }]);
  });

  const alone = `{"kind":"terminal",${meta},"body":`;
  const answered: [string, string, object][] = [
    ['a clean stream', header + clean, { kind: 'stream' }],
    ['a committed write', committed, { kind: 'response' }],
    [
      "the server's own deadline",
      `${alone}{"kind":"reason","reason":"deadline","stats":{"rows_returned":0}}}\n`,
      { kind: 'terminal', end: { body: { reason: 'deadline' } } },
    ],
  ];

  it.each(answered)('leaves an answer that ends before it: %s', async (_, text, end) => {
    const body = fed();
    const made = await dropped(body.answer);
    body.send(text);
    await pass(24_999);
    body.close();
    await pass();
    expect(vi.getTimerCount()).toBe(0);
    expect(made.ends()).toMatchObject([end]);
  });

  it.each(answered)('comes for %s whose body does not end', async (_, text) => {
    const made = await dropped(fed(text).answer);
    await pass(25_000);
    expect(made.ends()).toStrictEqual([overdue]);
  });

  describe.each<[string, number]>([
    ['20 s', 20_000],
    ["a read's 300 s", 300_000],
  ])('with a deadline of %s', (_, ms) => {
    /**
     * When Stop was asked, by the page's clock, and when the worker heard of it, both from the
     * statement's start; and until when the worker was then busy.
     */
    it.each<[string, number, number, 'stopped' | 'overdue', number, number?]>([
      ['Stop first', 1_000, 1_000, 'stopped', 1],
      ['the drop first', 24_000, 24_000, 'overdue', 1],
      ['both at once', 23_000, 23_000, 'stopped', 1],
      ['Stop first, both past when heard', 1_000, 26_000, 'stopped', 1],
      ['both at once, both past when heard', 23_000, 27_000, 'stopped', 1],
      ['the drop first, both past when heard', 24_000, 27_000, 'overdue', 0],
      ['Stop asked after the drop is due', 25_500, 25_500, 'overdue', 0],
      // Its clock is 10 s ahead: Stop counts from when it was heard, and is due at 24,000.
      ['Stop first, its clock ahead, both past when seen', 32_000, 22_000, 'stopped', 1, 35_000],
    ])('and the wait after Stop: %s', async (_, askedAt, heardAt, failure, cancels, busyAt) => {
      // What the table places near the drop of 20 s is as near to this one.
      const later = (at: number) => (at < 20_000 ? at : at + ms - 20_000);
      const [asked, heard] = [later(askedAt), later(heardAt)];
      const busy = busyAt && later(busyAt);
      const made = await dropped(unanswered, unanswered, ms);
      const sent = clock.now();
      // Heard late, no timer has run: the clock alone says that the instants have passed.
      if (heard > asked) clock.jump(heard);
      else await pass(heard);
      made.stop(sent + asked);
      const end = Math.max(heard, Math.min(Math.min(asked, heard) + 2_000, ms + 5_000));
      if (busy) {
        // No timer runs meanwhile; the first to run after it finds both past.
        clock.jump(busy - heard);
        await pass(2_000);
      } else if (end > heard) {
        await pass(end - heard - 1);
        expect(made.ends()).toEqual([]);
        await pass(1);
      } else await pass();
      expect(made.ends()).toStrictEqual([{ kind: 'failure', failure, status: null }]);
      expect(made.cancels()).toHaveLength(cancels);
      // A cancel that was sent is left to its own bound, whichever instant ended the statement.
      const sentStill = () => [made.cancels()[0]?.[1].signal.aborted, made.over()];
      if (cancels > 0) {
        expect(sentStill()).toEqual([false, false]);
        await pass(999);
        expect(sentStill()).toEqual([false, false]);
        await pass(1);
        expect(sentStill()).toEqual([true, true]);
      }
      expect([made.over(), vi.getTimerCount()]).toEqual([true, 0]);
    });
  });

  it('sends no cancel for a Stop that finds its verdict written', async () => {
    let fail = (_: Error) => {};
    // This fetch does not settle on its abort at once.
    const made = await dropped(() => new Promise((_, reject) => (fail = reject)));
    await pass(25_000);
    expect([made.statementAborted(), made.ends()]).toEqual([true, []]);
    made.stopNow();
    fail(new DOMException('aborted', 'AbortError'));
    await pass();
    expect([made.ends(), made.cancels()]).toStrictEqual([[{ ...overdue, status: null }], []]);
  });

  it.each(['write', 'auto'] as const)('tells a %s run as unknown', async (mode) => {
    const made = await connected(unanswered, { statement: unanswered, mode });
    expect(made.run.deadlineMs).toBe(20_000);
    await pass(25_000);
    await made.delivered();
    expect(await made.run.done).toStrictEqual({
      kind: 'failure',
      failure: 'overdue',
      status: null,
      state: 'unknown',
    });
    expect([made.calls.length, made.seen]).toStrictEqual([1, { released: {} }]);
  });

  it.each<[string, Answer, number | null, number]>([
    ['before any headers', unanswered, null, 0],
    ['with a row kept', fed(header + row).answer, 200, 1],
  ])('comes for a read at 305 s, %s: it failed', async (_, statement, status, batches) => {
    let rows = 0;
    const asked = clock.now();
    const made = await connected(unanswered, { statement, rows: () => rows++ });
    expect(made.run.deadlineMs).toBe(300_000);
    await pass(304_999 - (clock.now() - asked));
    expect(made.calls[0]?.[1].signal.aborted).toBe(false);
    await pass(1);
    expect(made.calls[0]?.[1].signal.aborted).toBe(true);
    await made.delivered();
    expect(await made.run.done).toStrictEqual({
      kind: 'failure',
      failure: 'overdue',
      status,
      state: 'failed',
    });
    // No cancel goes out, and the place is free.
    expect([rows, made.calls.length, made.seen]).toStrictEqual([batches, 1, { released: {} }]);
  });

  it('leaves a read that Stop gave up on just before it as stopped', async () => {
    const made = await connected(unanswered, { statement: unanswered });
    await pass(302_000);
    made.run.stop();
    await made.delivered();
    await pass(2_000);
    expect(await made.run.done).toMatchObject({ failure: 'stopped', state: 'stopped' });
    await pass(1_000);
    expect(made.seen).toStrictEqual({ released: {} });
  });
});
