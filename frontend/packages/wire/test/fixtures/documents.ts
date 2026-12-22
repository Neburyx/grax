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
const health = (capabilities: Capability[]): Health => ({
  state: 'running',
  activeReads: 1n,
  activeWrites: 0n,
  readQueueDepth: 2n,
  reservedBytes: 4096n,
  schedulerId: 7n,
  configFingerprint: 3735928559n,
  capabilities,
});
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

const unsupported = (name: string) => ({
  [`control.unsupported_version_${name}`]: 'version-mismatch' as const,
});

/** The decoders of whole documents other than results, with the cases each owns. */
export const DOCUMENT_DECODERS = [
  { decode: decodeErrorResponse, expected: errors, refused: unsupported('error_response') },
  {
    decode: decodeHealth,
    expected: {
      'health.capability_default': health([]),
      'health.capability_populated': health([fixtureCapability]),
    },
    refused: unsupported('health_response'),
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
