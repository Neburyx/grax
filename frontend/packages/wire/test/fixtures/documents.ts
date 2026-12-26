import {
  type Capability,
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
  decodeRequest,
  decodeRequestedDeadline,
  decodeSchema,
  ERROR_CODES,
  type Health,
} from '../../src/index.ts';
import { textOf } from './corpus.ts';

const person = { label: 'Person', property: 'name' };
const descriptor = { ...person, indexId: 0, generation: 0, state: 'online' };
const fixtureCapability: Capability = {
  id: 'cap.fixture.example',
  metadata: new Map([['example', 'fixture']]),
};
const health = (
  capabilities: Capability[],
  storageHealth: Health['storageHealth'],
  memoryPressure: Health['memoryPressure'],
  reasons: Health['reasons'],
  generation: bigint,
  holds: Health['holds'] = [],
): Health => ({
  state: 'running',
  activeReads: 1n,
  activeWrites: 0n,
  readQueueDepth: 2n,
  reservedBytes: 4096n,
  schedulerId: 7n,
  configFingerprint: 3735928559n,
  capabilities,
  storageEngine: 'rocksdb',
  schemaVersion: 5n,
  buildVersion: '0.1.0',
  storageHealth,
  memoryPressure,
  readiness: 'not_ready',
  reasons,
  generation,
  holds,
});
const unread = health(
  [],
  { state: 'unknown' },
  'unknown',
  ['storage_unknown', 'memory_pressure'],
  1n,
);
// Both numbers are above 2^53.
const stale = health(
  [fixtureCapability],
  {
    state: 'unknown',
    observedState: 'healthy',
    observedAgeMs: 9007199254740993n,
    backgroundErrors: 9007199254740993n,
  },
  'pressured',
  ['storage_unknown', 'maintenance', 'stalled', 'memory_pressure'],
  9007199254740993n,
  [{ reason: 'stalled', conditionObserved: 'unknown', remainingMs: 9007199254740993n }],
);
const atTheEntryLimit = Array.from({ length: 64 }, (_, at) => `cap.fixture.${at}`)
  .sort()
  .map((id) => ({ id, metadata: new Map<string, string>() }));

// One flat error case for each code, named for it; the message is the file's own, read apart from
// the decoder under test.
const errors = Object.fromEntries(
  ERROR_CODES.map((code) => {
    const name = code.toLowerCase();
    const { message } = JSON.parse(textOf(`error/${name}.json`)) as { message: string };
    return [`error.${name}`, { code, message, partialPlan: null }];
  }),
);

const deadlineWithPlan = {
  'error.deadline_exceeded_with_partial_plan': {
    code: 'DEADLINE_EXCEEDED',
    message: 'The operation deadline expired before commit.',
    partialPlan: { segments: [{ id: 0n, name: 'Unit', args: [], children: [], profile: null }] },
  },
};

const unsupported = (name: string) => ({
  [`control.unsupported_version_${name}`]: 'version-mismatch' as const,
});

const statement = (mode: string, more: object = {}) => ({
  queryHandle: 'ABEiM0RVZneImaq7zN3u_w',
  requestedDeadline: null,
  statement: 'RETURN 1 AS n',
  params: new Map(),
  mode,
  framing: 'json',
  ...more,
});
const int = (value: number) => ({ type: 'int', value });
const REQUESTS = {
  'request.framing_ndjson': statement('read', { framing: 'ndjson' }),
  'request.mode_auto': statement('auto'),
  'request.mode_read': statement('read'),
  'request.mode_write': statement('write', {
    statement: 'CREATE (:Fixture {name: $name})',
    params: new Map([['name', 'fixture']]),
  }),
  'request.params': statement('read', {
    statement: 'RETURN $i AS i',
    params: new Map<string, unknown>([
      ['b', true],
      ['f', { type: 'float', text: '1.5' }],
      ['i', int(42)],
      ['l', [int(1), 'two']],
      ['m', { type: 'map', entries: new Map([['k', int(3)]]) }],
      ['n', null],
      ['s', 'text'],
    ]),
  }),
  'request.requested_deadline': statement('read', { requestedDeadline: { timeoutMs: 5000n } }),
};

/** The decoders of whole documents other than results, with the cases each owns. */
export const DOCUMENT_DECODERS = [
  { decode: decodeRequest, expected: REQUESTS, refused: unsupported('request') },
  {
    decode: decodeErrorResponse,
    expected: { ...errors, ...deadlineWithPlan },
    refused: unsupported('error_response'),
  },
  {
    decode: decodeHealth,
    expected: {
      'health.capability_default': unread,
      'health.capability_populated': stale,
    },
    refused: unsupported('health_response'),
  },
  {
    decode: decodeReadiness,
    expected: {
      'health.readiness_populated': {
        readiness: 'not_ready',
        reasons: ['maintenance', 'stalled', 'memory_pressure'],
        holds: [
          { reason: 'stalled', conditionObserved: 'absent', remainingMs: 9007199254740993n },
          { reason: 'memory_pressure', conditionObserved: 'unknown', remainingMs: 4000n },
        ],
        generation: 9007199254740993n,
      },
    },
    refused: unsupported('readiness_response'),
  },
  {
    decode: decodeCapabilities,
    expected: {
      'control.capability_advertisement': [fixtureCapability],
      'control.bound_capability_entries_exact': atTheEntryLimit,
    },
    refused: {
      'control.bound_capability_entries_one_over': 'invalid-metadata' as const,
      ...unsupported('capability_advertisement'),
    },
  },
  {
    decode: decodeCancelRequest,
    expected: {
      'control.cancel_request': { handle: 'AAAAAAAAAAAAAAAAAAAAAA', reserved: new Map() },
    },
    refused: unsupported('cancel_request'),
  },
  {
    decode: decodeCancelResponse,
    expected: { 'control.cancel_response': undefined },
    refused: {},
  },
  {
    decode: decodeDeadline,
    expected: {
      'control.deadline_effective': { timeoutMs: 5000n, clamped: false },
      'control.deadline_clamped': { timeoutMs: 30000n, clamped: true },
    },
    refused: {},
  },
  {
    decode: decodeRequestedDeadline,
    expected: { 'control.deadline_requested': { timeoutMs: 5000n } },
    refused: {},
  },
  {
    decode: decodeQueryHandle,
    expected: { 'control.query_handle': 'ABEiM0RVZneImaq7zN3u_w' },
    refused: {},
  },
  {
    decode: decodeIndexJob,
    expected: {
      'admin.index_job': {
        ...descriptor,
        jobId: 0,
        kind: 'create',
        error: null,
        progress: 3n,
      },
      'admin.index_job_failed': {
        ...descriptor,
        jobId: 1,
        generation: 1,
        kind: 'create',
        state: 'failed',
        error: 'The index build failed.',
        progress: 3n,
      },
    },
    refused: unsupported('index_job'),
  },
  {
    decode: decodeIndexList,
    expected: { 'admin.index_list': [descriptor] },
    refused: unsupported('index_list'),
  },
  {
    decode: decodeSchema,
    expected: {
      'admin.schema': {
        labels: ['Person'],
        relationshipTypes: ['KNOWS'],
        propertyKeys: ['name', 'age'],
      },
    },
    refused: unsupported('schema_response'),
  },
  {
    decode: decodeIndexDdlRequest,
    expected: { 'admin.index_ddl_request': person },
    refused: unsupported('index_ddl_request'),
  },
];
