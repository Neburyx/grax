import { describe, expect, it } from 'vitest';
import {
  decodeCancelRequest,
  decodeCancelResponse,
  decodeCapabilities,
  decodeDeadline,
  decodeErrorResponse,
  decodeHealth,
  decodeIndexDdlRequest,
  decodeIndexJob,
  decodeIndexList,
  decodeQueryHandle,
  decodeReadiness,
  decodeRequestedDeadline,
  decodeSchema,
  ERROR_CODES,
  WireError,
  type WireErrorKind,
} from '../src/index.ts';
import {
  type Change,
  FLAT,
  HEALTH,
  JOB,
  OVER_U64,
  object,
  READINESS,
  SCHEMA,
  U64,
} from './text.ts';

const versioned = (members: Change, change: Change = {}) =>
  object({ format_version: '3', ...members, ...change });
const refuses = (decode: (text: string) => unknown, text: string, kind: WireErrorKind) =>
  expect(() => decode(text)).toThrow(new WireError(kind));
const without = (members: Change, decode: (text: string) => unknown) => {
  for (const name of Object.keys(members)) {
    refuses(decode, versioned(members, { [name]: undefined }), 'missing-member');
  }
};

const handle = `"${'A'.repeat(22)}"`;
const badHandles = ['null', '1', `"${'A'.repeat(21)}"`, `"${'A'.repeat(21)}B"`];

describe('flat error', () => {
  const flat = (change: Change) => versioned(FLAT, change);
  const profile = '{"rows":1,"work":1,"time_coarse":"1"}';
  const operator = (profiled: string, children = '') =>
    `{"id":0,"name":"n","args":[],"children":[${children}]${profiled}}`;
  const plan = (root: string) => `{"segments":[${root}]}`;

  it('needs a known code with the public message of that code', () => {
    without(FLAT, decodeErrorResponse);
    for (const code of ['"busy"', '"NEW_CODE"', '"__proto__"', '1']) {
      refuses(decodeErrorResponse, flat({ code }), 'invalid-member');
    }
    for (const message of ['"busy"', '""', '"/var/db: corrupt"']) {
      refuses(decodeErrorResponse, flat({ message }), 'non-canonical-message');
    }
    refuses(decodeErrorResponse, flat({ message: 'null' }), 'invalid-member');
    expect(ERROR_CODES).toHaveLength(42);
  });

  it('has none of the members of a terminal error', () => {
    for (const change of [{ kind: '"error"' }, { stats: '{}' }, { body: '{}' }]) {
      refuses(decodeErrorResponse, flat(change), 'unknown-member');
    }
  });

  it('may carry the plan profiled so far, held as any plan is', () => {
    const profiled = plan(operator(`,"profile":${profile}`));
    const { partialPlan } = decodeErrorResponse(flat({ partial_plan: profiled }));
    expect(partialPlan?.segments[0]?.profile).toEqual({ rows: 1n, work: 1n, timeCoarse: '1' });
    expect(decodeErrorResponse(flat({})).partialPlan).toBeNull();
    refuses(decodeErrorResponse, flat({ partial_plan: 'null' }), 'invalid-member');
    const mixed = plan(operator(`,"profile":${profile}`, operator('')));
    refuses(decodeErrorResponse, flat({ partial_plan: mixed }), 'mixed-profile');
    let deep = operator('');
    for (let level = 0; level < 65; level++) deep = operator('', deep);
    refuses(decodeErrorResponse, flat({ partial_plan: plan(deep) }), 'nesting-too-deep');
  });
});

describe('readiness', () => {
  const readiness = (change: Change) => versioned(READINESS, change);

  it('needs every member, and reads a generation above 2^53 exactly', () => {
    without(READINESS, decodeReadiness);
    refuses(decodeReadiness, readiness({ state: '"running"' }), 'unknown-member');
    expect(decodeReadiness(readiness({ generation: U64 })).generation).toBe(BigInt(U64));
    for (const value of [OVER_U64, '-1', '1.0', '"1"', 'null']) {
      refuses(decodeReadiness, readiness({ generation: value }), 'invalid-member');
    }
  });

  it('refuses what health refuses of the reasons and the holds', () => {
    const stalled = '{"reason":"stalled","condition_observed":"absent","remaining_ms":1}';
    const held = (holds: string) =>
      readiness({ readiness: '"not_ready"', reasons: '["stalled"]', holds });
    expect(decodeReadiness(held(`[${stalled}]`)).holds).toHaveLength(1);
    refuses(decodeReadiness, held(`[${stalled.replace('1}', '0}')}]`), 'invalid-metadata');
    refuses(decodeReadiness, readiness({ holds: `[${stalled}]` }), 'invalid-metadata');
    refuses(decodeReadiness, readiness({ readiness: '"not_ready"' }), 'invalid-metadata');
    refuses(decodeReadiness, readiness({ reasons: '["compacting"]' }), 'invalid-member');
  });
});

describe('health', () => {
  const health = (change: Change) => versioned(HEALTH, change);
  const counts = {
    active_reads: 'activeReads',
    active_writes: 'activeWrites',
    read_queue_depth: 'readQueueDepth',
    reserved_bytes: 'reservedBytes',
    scheduler_id: 'schedulerId',
    config_fingerprint: 'configFingerprint',
  } as const;

  it.each(Object.entries(counts))('reads %s as an exact u64', (name, field) => {
    for (const value of ['0', '9007199254740993', U64]) {
      expect(decodeHealth(health({ [name]: value }))[field]).toBe(BigInt(value));
    }
    for (const value of [OVER_U64, '-1', '1.0', '1e3', '"1"', 'null']) {
      refuses(decodeHealth, health({ [name]: value }), 'invalid-member');
    }
  });

  it('needs every member but the advertisement, and a known state', () => {
    without(HEALTH, decodeHealth);
    refuses(decodeHealth, health({ state: '"Running"' }), 'invalid-member');
    refuses(decodeHealth, health({ extra: '1' }), 'unknown-member');
    expect(decodeHealth(health({})).capabilities).toEqual([]);
  });

  it.each([
    ['storage_engine', 'storageEngine'],
    ['build_version', 'buildVersion'],
  ] as const)('reads %s as text of 1 to 64 bytes', (name, field) => {
    for (const value of ['a', 'a'.repeat(64)]) {
      expect(decodeHealth(health({ [name]: `"${value}"` }))[field]).toBe(value);
    }
    for (const value of ['', 'a'.repeat(65), 'é'.repeat(33)]) {
      refuses(decodeHealth, health({ [name]: `"${value}"` }), 'invalid-metadata');
    }
    for (const value of ['null', '1', '["a"]']) {
      refuses(decodeHealth, health({ [name]: value }), 'invalid-member');
    }
  });

  it('reads schema_version as a u32 above zero', () => {
    for (const value of ['1', '4294967295']) {
      expect(decodeHealth(health({ schema_version: value })).schemaVersion).toBe(BigInt(value));
    }
    refuses(decodeHealth, health({ schema_version: '0' }), 'invalid-metadata');
    for (const value of ['4294967296', '-1', '1.0', '"1"', 'null']) {
      refuses(decodeHealth, health({ schema_version: value }), 'invalid-member');
    }
  });

  it('reads the storage health, its large numbers exactly', () => {
    const read = (body: string) => decodeHealth(health({ storage_health: body })).storageHealth;
    expect(read('{"state":"failed"}')).toEqual({ state: 'failed' });
    const full =
      '{"state":"unknown","observed_state":"write_unavailable",' +
      `"observed_age_ms":9007199254740993,"background_errors":${U64}}`;
    expect(read(full)).toEqual({
      state: 'unknown',
      observedState: 'write_unavailable',
      observedAgeMs: 9007199254740993n,
      backgroundErrors: BigInt(U64),
    });
  });

  it('refuses a malformed storage health or memory pressure', () => {
    const refused = (body: string, kind: WireErrorKind) =>
      refuses(decodeHealth, health({ storage_health: body }), kind);
    for (const body of [
      '{"state":"healthy","observed_state":"healthy"}',
      '{"state":"healthy","observed_age_ms":1}',
      '{"state":"healthy","background_errors":1}',
    ]) {
      refused(body, 'invalid-metadata');
    }
    for (const body of ['null', '[]', '{"state":null}', '{"state":"degraded"}']) {
      refused(body, 'invalid-member');
    }
    refused('{}', 'missing-member');
    refused('{"state":"healthy","extra":1}', 'unknown-member');
    refused(
      '{"state":"healthy","observed_state":"healthy","observed_age_ms":-1}',
      'invalid-member',
    );
    for (const value of ['null', '1', '"normal"']) {
      refuses(decodeHealth, health({ memory_pressure: value }), 'invalid-member');
    }
  });

  it('reads the readiness answer, its reasons and the generation', () => {
    const read = decodeHealth(
      health({
        readiness: '"not_ready"',
        reasons: '["draining","stalled","scheduler_failing"]',
        generation: U64,
      }),
    );
    expect(read.readiness).toBe('not_ready');
    expect(read.reasons).toEqual(['draining', 'stalled', 'scheduler_failing']);
    expect(read.generation).toBe(BigInt(U64));
    const degraded = health({ readiness: '"degraded"', reasons: '["scheduler_failing"]' });
    expect(decodeHealth(degraded).readiness).toBe('degraded');
  });

  it('refuses reasons out of order or repeated, and an answer they do not give', () => {
    const cases: [string, string, WireErrorKind][] = [
      ['"not_ready"', '["memory_pressure","stalled"]', 'invalid-metadata'],
      ['"not_ready"', '["stalled","stalled"]', 'invalid-metadata'],
      ['"not_ready"', '[]', 'invalid-metadata'],
      ['"ready"', '["draining"]', 'invalid-metadata'],
      ['"not_ready"', '["scheduler_failing"]', 'invalid-metadata'],
      ['"degraded"', '["stalled"]', 'invalid-metadata'],
      ['"Ready"', '[]', 'invalid-member'],
      ['"not_ready"', '["compacting"]', 'invalid-member'],
      ['"not_ready"', '[null]', 'invalid-member'],
      ['"not_ready"', '[{"storage_unknown":null},"memory_pressure"]', 'invalid-member'],
      ['"ready"', 'null', 'invalid-member'],
    ];
    for (const [readiness, reasons, kind] of cases) {
      refuses(decodeHealth, health({ readiness, reasons }), kind);
    }
    refuses(decodeHealth, health({ generation: '-1' }), 'invalid-member');
  });

  const held = (reason: string, rest = '"condition_observed":"absent","remaining_ms":1') =>
    `{"reason":${reason},${rest}}`;
  const stalled = held('"stalled"');
  const pressured = held(
    '"memory_pressure"',
    `"condition_observed":"unknown","remaining_ms":${U64}`,
  );
  const withHolds = (holds: string) =>
    health({
      readiness: '"not_ready"',
      reasons: '["draining","stalled","memory_pressure"]',
      holds,
    });

  it('reads the held conditions in the order of the reasons', () => {
    expect(decodeHealth(withHolds(`[${stalled},${pressured}]`)).holds).toEqual([
      { reason: 'stalled', conditionObserved: 'absent', remainingMs: 1n },
      { reason: 'memory_pressure', conditionObserved: 'unknown', remainingMs: BigInt(U64) },
    ]);
  });

  it('refuses a hold that does not fit the reasons or is not one', () => {
    const rest = (observed: string, left: string) =>
      held('"stalled"', `"condition_observed":${observed},"remaining_ms":${left}`);
    const cases: [string, WireErrorKind][] = [
      [`[${pressured},${stalled}]`, 'invalid-metadata'],
      [`[${stalled},${stalled}]`, 'invalid-metadata'],
      [`[${held('"draining"')}]`, 'invalid-metadata'],
      [`[${rest('"absent"', '0')}]`, 'invalid-metadata'],
      [`[${held('"compacting"')}]`, 'invalid-member'],
      [`[${held('{"stalled":null}')}]`, 'invalid-member'],
      [`[${rest('"present"', '1')}]`, 'invalid-member'],
      [`[${rest('{"absent":null}', '1')}]`, 'invalid-member'],
      [`[${rest('"absent"', '-1')}]`, 'invalid-member'],
      [`[${held('"stalled"', '"condition_observed":"absent"')}]`, 'missing-member'],
      ['[null]', 'invalid-member'],
      ['null', 'invalid-member'],
    ];
    for (const [holds, kind] of cases) refuses(decodeHealth, withHolds(holds), kind);
    refuses(decodeHealth, health({ holds: `[${stalled}]` }), 'invalid-metadata');
  });

  it('judges the advertisement by its own version', () => {
    const nested = (capabilities: string) => health({ capabilities });
    refuses(decodeHealth, nested('null'), 'invalid-member');
    refuses(decodeHealth, nested('{"entries":[]}'), 'missing-member');
    for (const rest of ['', ',"x":0', ',"entries":1,"entries":1']) {
      refuses(decodeHealth, nested(`{"format_version":1${rest}}`), 'version-mismatch');
    }
    refuses(decodeHealth, nested('{"format_version":3}'), 'missing-member');
    refuses(decodeHealth, nested('{"format_version":3,"entries":[],"x":0}'), 'unknown-member');
  });

  it('reports a newer advertisement before any fault of a health field, not before an unknown one', () => {
    const capabilities = '{"format_version":1,"entries":[]}';
    for (const change of [{ state: '"future"' }, { state: undefined }, { active_reads: '-1' }]) {
      refuses(decodeHealth, health({ ...change, capabilities }), 'version-mismatch');
    }
    refuses(decodeHealth, health({ extra: '1', capabilities }), 'unknown-member');
  });
});

describe('advertisement', () => {
  const advertised = (...entries: string[]) => versioned({ entries: `[${entries.join(',')}]` });
  const entry = (id: string, metadata = '{"reserved":{}}') => `{"id":${id},"metadata":${metadata}}`;

  it('has ids of the allowed characters, strictly ascending by byte', () => {
    const ids = ['"-"', '"."', '"0"', '"A"', '"_"', '"a"', '"a.b"'];
    expect(decodeCapabilities(advertised(...ids.map((id) => entry(id))))).toHaveLength(ids.length);
    for (const pair of [
      ['"b"', '"a"'],
      ['"a"', '"a"'],
      ['"a"', '"B"'],
    ]) {
      refuses(decodeCapabilities, advertised(...pair.map((id) => entry(id))), 'invalid-metadata');
    }
    for (const id of ['""', '"a b"', '"a/b"', '"\\u00e9"']) {
      refuses(decodeCapabilities, advertised(entry(id)), 'invalid-metadata');
    }
    refuses(decodeCapabilities, advertised(entry('1')), 'invalid-member');
  });

  it('has closed entries, and metadata open only beside its reserved strings', () => {
    refuses(decodeCapabilities, advertised('{"id":"a"}'), 'missing-member');
    refuses(decodeCapabilities, advertised('{"metadata":{"reserved":{}}}'), 'missing-member');
    const extra = entry('"a"').replace(/}$/, ',"x":0}');
    refuses(decodeCapabilities, advertised(extra), 'unknown-member');
    refuses(decodeCapabilities, advertised(entry('"a"', '{}')), 'missing-member');
    refuses(decodeCapabilities, advertised(entry('"a"', '[]')), 'invalid-member');
    refuses(decodeCapabilities, advertised(entry('"a"', '{"reserved":[]}')), 'invalid-member');
    for (const value of ['1', 'null', '{}']) {
      const metadata = `{"reserved":{"k":${value}}}`;
      refuses(decodeCapabilities, advertised(entry('"a"', metadata)), 'invalid-metadata');
    }
    const twice = '{"reserved":{"k":"","k":""}}';
    refuses(decodeCapabilities, advertised(entry('"a"', twice)), 'duplicate-key');
    const beside = '{"reserved":{"__proto__":"v","":""},"later":[1]}';
    expect(decodeCapabilities(advertised(entry('"a"', beside)))[0]?.metadata).toEqual(
      new Map([
        ['__proto__', 'v'],
        ['', ''],
      ]),
    );
  });
});

describe('control', () => {
  const cancel = (change: Change) => versioned({ handle }, change);

  it('takes a cancel request with a canonical handle', () => {
    refuses(decodeCancelRequest, cancel({ handle: undefined }), 'missing-member');
    for (const bad of badHandles) {
      refuses(decodeCancelRequest, cancel({ handle: bad }), 'invalid-member');
    }
    refuses(decodeCancelRequest, cancel({ extra: '1' }), 'unknown-member');
  });

  it('lets control, and only control, hold members beside its reserved strings', () => {
    const control = (text: string) => cancel({ control: text });
    const open = '{"reserved":{"k":"v"},"later":{"a":1}}';
    expect(decodeCancelRequest(control(open)).reserved).toEqual(new Map([['k', 'v']]));
    expect(decodeCancelRequest(cancel({})).reserved).toEqual(new Map());
    refuses(decodeCancelRequest, control('null'), 'invalid-member');
    refuses(decodeCancelRequest, control('{}'), 'missing-member');
    refuses(decodeCancelRequest, control('{"reserved":{},"x":0,"x":0}'), 'duplicate-key');
    refuses(decodeCancelRequest, control('{"reserved":{"k":1}}'), 'invalid-metadata');
    const nine = Array.from({ length: 9 }, (_, at) => `"${at}":""`).join(',');
    refuses(decodeCancelRequest, control(`{"reserved":{${nine}}}`), 'invalid-metadata');
  });

  it('takes an acknowledgement with nothing but its version', () => {
    expect(decodeCancelResponse(versioned({}))).toBeUndefined();
    refuses(decodeCancelResponse, versioned({ cancelled: 'true' }), 'unknown-member');
    refuses(decodeCancelResponse, '{"format_version":1,"x":0}', 'version-mismatch');
    refuses(decodeCancelResponse, '{}', 'missing-member');
    refuses(decodeCancelResponse, '{"format_version":3,"format_version":3}', 'duplicate-key');
  });

  it('takes a deadline with exactly its members', () => {
    const effective = { timeout_ms: U64, clamped: 'true' };
    expect(decodeDeadline(object(effective)).timeoutMs).toBe(BigInt(U64));
    expect(decodeRequestedDeadline(object({ timeout_ms: U64 })).timeoutMs).toBe(BigInt(U64));
    refuses(decodeDeadline, object({ timeout_ms: '1' }), 'missing-member');
    refuses(decodeDeadline, object({ ...effective, x: '0' }), 'unknown-member');
    refuses(decodeDeadline, object({ ...effective, clamped: '1' }), 'invalid-member');
    refuses(decodeRequestedDeadline, object({}), 'missing-member');
    refuses(decodeRequestedDeadline, object(effective), 'unknown-member');
    for (const timeout_ms of [OVER_U64, '"1"', 'null']) {
      refuses(decodeRequestedDeadline, object({ timeout_ms }), 'invalid-member');
    }
  });

  it('takes a handle only in its canonical spelling', () => {
    for (const bad of badHandles) refuses(decodeQueryHandle, bad, 'invalid-member');
  });
});

describe('index documents', () => {
  const job = (change: Change) => versioned(JOB, change);
  const descriptor: Change = {
    label: '"l"',
    property: '"p"',
    index_id: '0',
    generation: '0',
    state: '"online"',
  };
  const list = (change: Change) =>
    versioned({ indexes: `[${object({ ...descriptor, ...change })}]` });

  it('reads a job with or without its error and progress, never null', () => {
    without(JOB, decodeIndexJob);
    expect(decodeIndexJob(job({}))).toMatchObject({ error: null, progress: null });
    expect(decodeIndexJob(job({ error: '"e"', progress: '"0"' }))).toMatchObject({
      error: 'e',
      progress: 0n,
    });
    for (const value of ['9007199254740993', U64]) {
      expect(decodeIndexJob(job({ progress: `"${value}"` })).progress).toBe(BigInt(value));
    }
    for (const progress of [`"${OVER_U64}"`, '"01"', '"+1"', '""', '1', 'null']) {
      refuses(decodeIndexJob, job({ progress }), 'invalid-member');
    }
    refuses(decodeIndexJob, job({ error: 'null' }), 'invalid-member');
    refuses(decodeIndexJob, job({ extra: '1' }), 'unknown-member');
    refuses(decodeIndexJob, job({ kind: '"Create"' }), 'invalid-member');
    refuses(decodeIndexJob, job({ state: '"gone"' }), 'invalid-member');
  });

  it('holds each number of a job and a descriptor to u32', () => {
    for (const name of ['job_id', 'index_id', 'generation']) {
      expect(() => decodeIndexJob(job({ [name]: '4294967295' }))).not.toThrow();
      refuses(decodeIndexJob, job({ [name]: '4294967296' }), 'invalid-member');
    }
    for (const name of ['index_id', 'generation']) {
      expect(() => decodeIndexList(list({ [name]: '4294967295' }))).not.toThrow();
      refuses(decodeIndexList, list({ [name]: '4294967296' }), 'invalid-member');
    }
  });

  it('has closed descriptors, with the states of an index and not of a job', () => {
    for (const name of Object.keys(descriptor)) {
      refuses(decodeIndexList, list({ [name]: undefined }), 'missing-member');
    }
    refuses(decodeIndexList, list({ format_version: '3' }), 'unknown-member');
    refuses(decodeIndexList, list({ state: '"removed"' }), 'invalid-member');
    const twice = list({}).replace('"label":', '"label":"l","label":');
    refuses(decodeIndexList, twice, 'duplicate-key');
  });

  it('reads a schema and an index request with every member a string or strings', () => {
    without(SCHEMA, decodeSchema);
    for (const name of Object.keys(SCHEMA)) {
      for (const value of ['"a"', '[1]', 'null']) {
        refuses(decodeSchema, versioned(SCHEMA, { [name]: value }), 'invalid-member');
      }
    }
    const request = { label: '"l"', property: '"p"' };
    without(request, decodeIndexDdlRequest);
    for (const name of Object.keys(request)) {
      refuses(decodeIndexDdlRequest, versioned(request, { [name]: '1' }), 'invalid-member');
    }
  });
});
