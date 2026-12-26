import { expect } from 'vitest';
import { decodeResponse, WireError, type WireErrorKind } from '../src/index.ts';

export type Change = Record<string, string | undefined>;

/** An object from the written text of each member; `undefined` leaves a member out. */
export const object = (members: Change) =>
  `{${Object.entries(members)
    .flatMap(([name, value]) => (value === undefined ? [] : [`"${name}":${value}`]))
    .join(',')}}`;

export const response = (body: string, change: Change = {}) =>
  object({ format_version: '3', body, ...change });

export const refuses = (text: string, kind: WireErrorKind) =>
  expect(() => decodeResponse(text)).toThrow(new WireError(kind));

export const U64 = '18446744073709551615';
export const OVER_U64 = '18446744073709551616';

export const header = (columns = '["n"]') =>
  object({ kind: '"header"', format_version: '3', columns });
export const row = (values = '[1]') => object({ kind: '"row"', values });
export const terminal = (body: string, change: Change = {}) =>
  object({ kind: '"terminal"', format_version: '3', body, ...change });

export const clean = (count: number | string = 0) =>
  `{"kind":"clean","stats":{"rows_returned":${count}}}`;
export const stopped = (reason: string, count: number | string = 0) =>
  `{"kind":"reason","reason":"${reason}","stats":{"rows_returned":${count}}}`;
export const failed = (change: Change = {}) =>
  object({
    kind: '"error"',
    code: '"INTERNAL_ERROR"',
    message: '"An internal error occurred."',
    ...change,
  });

// The members of each document, after its version.
export const FLAT: Change = { code: '"BUSY"', message: '"The database is busy; try again later."' };
export const HEALTH: Change = {
  state: '"running"',
  active_reads: '0',
  active_writes: '0',
  read_queue_depth: '0',
  reserved_bytes: '0',
  scheduler_id: '0',
  config_fingerprint: '0',
  storage_engine: '"e"',
  schema_version: '1',
  build_version: '"v"',
  storage_health: '{"state":"healthy"}',
  memory_pressure: '"clear"',
  readiness: '"ready"',
  reasons: '[]',
  generation: '1',
  holds: '[]',
};
export const READINESS: Change = {
  readiness: '"ready"',
  reasons: '[]',
  holds: '[]',
  generation: '1',
};
export const JOB: Change = {
  job_id: '0',
  kind: '"create"',
  index_id: '0',
  generation: '0',
  label: '"l"',
  property: '"p"',
  state: '"online"',
};
export const SCHEMA: Change = { labels: '[]', relationship_types: '[]', property_keys: '[]' };
