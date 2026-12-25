/** What an end means for the statement: one table of error codes and reasons, in two columns. */
import type { ErrorCode, StatementMode, TerminalBody, TerminalReason } from '@grax/wire';
import type { RunEnd } from './protocol.ts';

export type State =
  'complete' | 'cut' | 'committed' | 'stopped' | 'deadline' | 'failed' | 'unknown';

export interface Verdict {
  state: State;
  /** Fixed words for the user, where the state alone says too little. */
  text?: string;
}

/**
 * Read mode, then every other mode. Read mode can write nothing, so it is never `unknown`. Outside
 * it only a proven effect is definite: `failed`, `stopped` and `deadline` there say that nothing
 * was committed.
 */
type Row = readonly [read: State, other: State];

/**
 * Some rows hold only because a storage write that fails or unwinds after its first staged change
 * makes its transaction rollback-only: one that several writes share then commits nothing that the
 * failed one staged. Every such row, and no other, takes its value from here.
 */
const ROLLED_BACK = { stopped: 'stopped', deadline: 'deadline', refused: 'failed' } as const;

const FAILED: Row = ['failed', 'failed'];
const UNKNOWN: Row = ['failed', 'unknown'];

const MAY_HAVE_RUN = 'the statement was refused or may already have run';

// Where each is raised. The lines cited in this table and the next are those of commit 859cc56.
// After each `failed` outside read mode comes the reason nothing was committed: the check runs
// before any write, or an error there rolls the transaction back.
const CODES: Record<ErrorCode, Row> = {
  // Refused before a transaction exists, or while the statement is bound.
  SYNTAX_ERROR: FAILED, // crates/grax-query/src/lexer.rs:145, parser.rs:118
  UNSUPPORTED_STATEMENT: FAILED, // crates/grax-query/src/parser.rs:120, execute.rs:2011
  UNSUPPORTED_VERSION: FAILED, // crates/grax-wire/src/codec.rs:195
  UNDEFINED_VARIABLE: FAILED, // crates/grax-query/src/bind.rs:771
  UNKNOWN_FUNCTION: FAILED, // crates/grax-query/src/bind.rs:791
  INVALID_QUERY: FAILED, // crates/grax-query/src/bind.rs:786, mapped :189
  REQUEST_TOO_LARGE: FAILED, // crates/grax-server/src/http.rs:1481
  // Raised while the statement runs, ahead of the commit: any error rolls back.
  UNKNOWN_PARAMETER: FAILED, // crates/grax-query/src/execute.rs:2023
  TYPE_ERROR: FAILED, // crates/grax-traverse/src/create.rs:316, mapped error.rs:62
  DDL_REQUIRES_AUTO_COMMIT: FAILED, // crates/grax-query/src/execute.rs:2009
  // Not quite so for this one and `INDEX_NOT_FOUND`: where Rust code made an index by id over names
  // never stored, which no client of a server can do, a `DROP INDEX` that fails so can leave the
  // two names stored. No node, edge, property or index definition changes, but the names then show
  // in `GET /schema`, and `GET /indexes`, which could not name that index before, can answer.
  WRITE_TOO_LARGE: FAILED, // crates/grax-storage/src/db.rs:4741, :6336
  ARITHMETIC_OVERFLOW: FAILED, // crates/grax-traverse/src/aggregate.rs:144
  NODE_NOT_FOUND: FAILED, // crates/grax-storage/src/db.rs:6363, :8050
  MISSING_ENDPOINT: FAILED, // crates/grax-storage/src/db.rs:5691
  INDEX_ENCODING_ERROR: FAILED, // crates/grax-storage/src/db.rs:5924, :6204
  INDEX_ALREADY_EXISTS: FAILED, // crates/grax-storage/src/db.rs:6465
  // With the exception told at `WRITE_TOO_LARGE`.
  INDEX_NOT_FOUND: FAILED, // crates/grax-storage/src/db.rs:6565
  // The store refused the write before the engine saw it. A resent copy of a statement whose
  // first answer was lost is refused for its handle while the server remembers it.
  STORAGE_UNAVAILABLE: FAILED, // crates/grax-storage/src/kv/latch.rs:74
  // Refused for who sent it or how it was addressed, before anything of it runs.
  NOT_PERMITTED: FAILED,
  // These can follow changes that the same statement has staged.
  EDGE_NOT_FOUND: ['failed', ROLLED_BACK.refused], // crates/grax-storage/src/db.rs:5781, :8106
  NODE_HAS_EDGES: ['failed', ROLLED_BACK.refused], // crates/grax-storage/src/db.rs:5842
  // Nothing was committed: the stop is checked before the commit, and a write that failed partway
  // has already made its transaction rollback-only.
  CANCELLED: ['stopped', ROLLED_BACK.stopped], // crates/grax-storage/src/db.rs:5419
  DEADLINE_EXCEEDED: ['deadline', ROLLED_BACK.deadline], // crates/grax-storage/src/db.rs:5422
  // A resent copy of a statement can get these two, and a commit can report `BUSY`.
  INVALID_ARGUMENT: UNKNOWN, // crates/grax-server/src/query_registry.rs:247, :581
  BUSY: UNKNOWN, // crates/grax-server/src/query_registry.rs:246, writer.rs:208
  // A commit can report these, or they can follow one.
  OUTCOME_UNKNOWN: UNKNOWN, // crates/grax-storage/src/kv/write.rs:32
  IO_ERROR: UNKNOWN, // crates/grax-storage/src/kv/rocks_impl/status.rs:79
  CORRUPTION: UNKNOWN, // crates/grax-storage/src/kv/rocks_impl/status.rs:105
  INTERNAL_ERROR: UNKNOWN, // crates/grax-server/src/writer.rs:203
  CODEC_ERROR: UNKNOWN, // crates/grax-server/src/http.rs:803
  CAPACITY_ERROR: UNKNOWN, // crates/grax-storage/src/lib.rs:387, :405
  // Not shown to come only before a commit.
  RESOURCE_LIMIT: UNKNOWN, // crates/grax-traverse/src/error.rs:55
  RESPONSE_BUFFER_OVERFLOW: UNKNOWN, // crates/grax-wire/src/error.rs:48
  DATABASE_BUSY: UNKNOWN, // crates/grax-storage/src/lib.rs:388
  SCHEDULER_ALREADY_RUNNING: UNKNOWN, // crates/grax-storage/src/lib.rs:393
  SCHEDULER_PANICKED: UNKNOWN, // crates/grax-storage/src/scheduler.rs:101
  SCHEDULER_STOPPED: UNKNOWN, // crates/grax/src/lib.rs:345
  ALREADY_SERVING: UNKNOWN, // crates/grax-core/src/serving.rs:113
  INVALID_CONFIGURATION: UNKNOWN, // crates/grax-storage/src/lib.rs:394
  UNSUPPORTED_FILE: UNKNOWN, // crates/grax-storage/src/lib.rs:380
  MIGRATION_REQUIRED: UNKNOWN, // crates/grax-storage/src/lib.rs:381
  INDEX_JOB_NOT_FOUND: UNKNOWN, // crates/grax-server/src/http.rs:810
};

const REASONS: Record<TerminalReason, Row> = {
  // A reason can be claimed only while the statement can still be stopped, and then nothing is
  // committed (crates/grax-server/src/query_registry.rs:345, :379).
  deadline: ['deadline', ROLLED_BACK.deadline], // crates/grax-server/src/read_executor.rs:1085
  cancelled: ['stopped', ROLLED_BACK.stopped], // crates/grax-server/src/http.rs:149
  administrative_termination: ['stopped', ROLLED_BACK.stopped], // crates/grax-server/src/http.rs:149
  // The server is not seen to send these two; the second says that a commit was under way.
  disconnect: UNKNOWN, // crates/grax-server/src/http.rs:152
  commit_critical: UNKNOWN, // crates/grax-server/src/http.rs:152
};

function ofCode(code: ErrorCode, column: 0 | 1): Verdict {
  const state = CODES[code][column];
  return code === 'INVALID_ARGUMENT' && column === 1 ? { state, text: MAY_HAVE_RUN } : { state };
}

function ofBody(body: TerminalBody, column: 0 | 1): Verdict {
  if (body.kind === 'clean') return { state: 'complete' };
  return body.kind === 'reason'
    ? { state: REASONS[body.reason][column] }
    : ofCode(body.code, column);
}

/** `mode` is the one the statement was sent with. */
export function classify(mode: StatementMode, end: RunEnd): Verdict {
  const column = mode === 'read' ? 0 : 1;
  const unread: Verdict = { state: column === 0 ? 'failed' : 'unknown' };
  switch (end.kind) {
    case 'response':
      return { state: end.response.body.kind === 'committed' ? 'committed' : 'complete' };
    // Only a read sends a header, whatever mode it was sent in. A cut comes after one.
    case 'cut':
      return { state: 'cut' };
    case 'stream':
      return ofBody(end.end.body, 0);
    case 'terminal':
      return ofBody(end.end.body, column);
    case 'refused':
      return ofCode(end.error.code, column);
    case 'version-mismatch':
      return end.source === 'answer' ? unread : ofCode('UNSUPPORTED_VERSION', column);
    case 'failure':
      if (end.neverSent) return { state: 'failed' };
      // Given up on after Stop: what a write did is not known.
      if (end.failure === 'stopped' && column === 0) return { state: 'stopped' };
      return unread;
  }
}
