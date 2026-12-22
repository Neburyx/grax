import { type Cell, cellAt, type Members } from './cells.ts';
import {
  booleanIn,
  checkVersion,
  itemsOf,
  member,
  objectOf,
  only,
  stringIn,
  U32_MAX,
  U64_MAX,
  unsigned,
} from './document.ts';
import { WireError } from './error.ts';
import { type Plan, planOf } from './plan.ts';
import { type Node, readDocument } from './reader.ts';

const STATES = ['building', 'online', 'failed', 'cancelled', 'dropping', 'removed'] as const;

export type IndexJobState = (typeof STATES)[number];

export type EffectiveDeadline = { timeoutMs: bigint; clamped: boolean };

export type ResponseBody =
  | { kind: 'rows' | 'write'; columns: string[]; rows: Cell[][] }
  | { kind: 'ddl'; jobId: number; indexId: number; generation: number; state: IndexJobState }
  | { kind: 'plan'; plan: Plan }
  | { kind: 'committed' };

/** The answer of a statement that completed. */
export type WireResponse = Metadata & { body: ResponseBody };

export type Metadata = { handle: string | null; effectiveDeadline: EffectiveDeadline | null };

/** 16 bytes in unpadded base64url: the last character carries two bits. */
function handleOf(text: string, node: Node): string {
  const handle = stringIn(text, node);
  if (!/^[A-Za-z0-9_-]{21}[AQgw]$/.test(handle)) throw new WireError('invalid-member');
  return handle;
}

function deadlineOf(text: string, node: Node): EffectiveDeadline {
  const members = only(objectOf(text, node), 'timeout_ms', 'clamped');
  return {
    timeoutMs: unsigned(text, member(members, 'timeout_ms'), U64_MAX),
    clamped: booleanIn(member(members, 'clamped')),
  };
}

/** The handle and the deadline of an envelope; each may be `null` or absent. */
export function metadataOf(text: string, members: Members): Metadata {
  const handle = members.get('handle');
  const deadline = members.get('effective_deadline');
  return {
    handle: handle && handle.kind !== 'null' ? handleOf(text, handle) : null,
    effectiveDeadline: deadline && deadline.kind !== 'null' ? deadlineOf(text, deadline) : null,
  };
}

/** Columns and rows that agree with each other and with the declared count. */
function tableOf(text: string, members: Members) {
  only(members, 'kind', 'columns', 'rows', 'stats');
  const columns = itemsOf(member(members, 'columns')).map((name) => stringIn(text, name));
  const rows = itemsOf(member(members, 'rows')).map((row) =>
    itemsOf(row).map((cell) => cellAt(text, cell)),
  );
  const stats = only(objectOf(text, member(members, 'stats')), 'rows_returned');
  const declared = unsigned(text, member(stats, 'rows_returned'), U64_MAX);
  if (rows.some((row) => row.length !== columns.length) || declared !== BigInt(rows.length)) {
    throw new WireError('row-shape');
  }
  return { columns, rows };
}

function bodyOf(text: string, node: Node): ResponseBody {
  const members = objectOf(text, node);
  const u32 = (name: string) => Number(unsigned(text, member(members, name), U32_MAX));
  const kind = stringIn(text, member(members, 'kind'));
  switch (kind) {
    case 'rows':
    case 'write':
      return { kind, ...tableOf(text, members) };
    case 'ddl': {
      only(members, 'kind', 'job_id', 'index_id', 'generation', 'state');
      const written = stringIn(text, member(members, 'state'));
      const state = STATES.find((known) => known === written);
      if (!state) throw new WireError('invalid-member');
      return {
        kind,
        jobId: u32('job_id'),
        indexId: u32('index_id'),
        generation: u32('generation'),
        state,
      };
    }
    case 'plan':
      only(members, 'kind', 'plan');
      return { kind, plan: planOf(text, member(members, 'plan')) };
    case 'committed':
      only(members, 'kind');
      return { kind };
    default:
      throw new WireError('invalid-member');
  }
}

/** Decodes the answer of a completed statement, strictly. The document has no limit of its own. */
export function decodeResponse(text: string): WireResponse {
  const root = readDocument(text);
  checkVersion(text, root);
  const members = only(
    objectOf(text, root),
    'format_version',
    'handle',
    'effective_deadline',
    'body',
  );
  return { ...metadataOf(text, members), body: bodyOf(text, member(members, 'body')) };
}
