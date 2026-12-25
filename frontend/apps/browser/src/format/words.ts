/** What a card says of how a run ended. It says no more than is known. */
import { DEFAULT_DEADLINE_MS, type RunResult } from '@grax/client';
import type {
  ErrorCode,
  ResponseBody,
  StatementMode,
  TerminalBody,
  TerminalReason,
} from '@grax/wire';
import { PRODUCT } from '../name.ts';

/** The end, by name. */
export type Mark =
  | 'Running'
  | 'Complete'
  | 'Saved'
  | 'Saved, no details'
  | 'Cut'
  | 'Stopped'
  | 'Time limit reached'
  | 'Failed'
  | 'Ended early'
  | 'Outcome unknown';

export interface Words {
  mark: Exclude<Mark, 'Running'>;
  said: string[];
  /** A whole answer of which not every row is kept. */
  partial?: true;
  /** Read-only is offered: the run may have written and had the usual time limit, which it reached. */
  suggest?: true;
}

/** What was sent with the statement, as far as the words turn on it. */
export interface Sent {
  mode: StatementMode;
  deadlineMs?: number;
}

export const NONE = 'The statement completed with no rows to show.';
const PARTIAL = 'The plan shows what was measured up to then.';
/** Said beside the code a refused change has, which other statements get too: not as the cause. */
const READ_REFUSES = 'This run was read-only: a statement that changes data is refused.';
const NARROW = 'The console asks for up to 5 minutes. Narrow the statement or add a LIMIT.';
const SUGGESTS =
  'If this statement only reads, turn on Read-only and run it again. A read-only run asks for up to 5 minutes.';
export const VERSIONS = 'This server and this page speak different wire versions. Reload the page.';

const MARKS: Record<RunResult['state'], Words['mark']> = {
  complete: 'Complete',
  cut: 'Cut',
  committed: 'Saved, no details',
  stopped: 'Stopped',
  deadline: 'Time limit reached',
  failed: 'Failed',
  unknown: 'Outcome unknown',
};

const REASONS: Record<TerminalReason, string> = {
  cancelled: 'The server ended the answer because the statement was cancelled.',
  administrative_termination:
    'The server ended the answer because an administrator terminated the statement.',
  deadline: 'The server ended the answer at the time limit.',
  disconnect: 'The server ended the answer because the connection was lost.',
  commit_critical: 'The server ended the answer while a commit was under way.',
};

const KEEPS = `${PRODUCT} keeps at most 10,000 rows or 50 MiB of a result in this page. The page stopped receiving rows and requested cancellation. Add a LIMIT, or count and group in the statement.`;

/** A time in seconds, as much of a second as there is. */
function seconds(ms: bigint): string {
  const rest = `${ms % 1000n}`.padStart(3, '0').replace(/0+$/, '');
  return `${ms / 1000n}${rest && `.${rest}`} s`;
}

/** The server's figure where it gave one; what the page asked for is not the limit it had. */
function limited({ deadlineMs }: Sent, effective: bigint | undefined): string {
  if (effective !== undefined) {
    return `The server ended the answer at the ${seconds(effective)} time limit.`;
  }
  if (deadlineMs === undefined) return REASONS.deadline;
  return `${REASONS.deadline} The page asked for ${seconds(BigInt(deadlineMs))}.`;
}

type Failure = Extract<RunResult, { kind: 'failure' }>['failure'];

const FAILURES: Record<Failure, string> = {
  network: 'The connection to the server broke.',
  malformed: "The server's answer could not be read.",
  'too-large': 'The server sent more than the page accepts.',
  aborted: 'The request was abandoned.',
  stopped:
    'Stopped waiting for the answer. The page asked the server to cancel; the statement may still be running there.',
  overdue: 'No complete answer came in time.',
  worker: "The page's background task stopped. Reload the page.",
  sink: 'The page could not take the rows.',
  closed: 'The page closed the request.',
};

/** The server's fixed message, or the sentence of the reason that the code stands for. */
function coded(code: ErrorCode, message: string, deadline: string): string {
  if (code === 'CANCELLED') return REASONS.cancelled;
  if (code === 'DEADLINE_EXCEEDED') return deadline;
  return `${message} (${code})`;
}

/** Of an answer that came whole. */
function answered(body: ResponseBody, rowsDropped: number, mode: StatementMode): string[] {
  switch (body.kind) {
    case 'committed':
      return ['The statement committed. The server could not return its result details.'];
    case 'ddl':
      return [`Index job ${body.jobId}: ${body.state}.`];
    case 'plan':
      if (!body.plan.segments.some(({ profile }) => profile)) return ['Plan only, nothing ran.'];
      return [
        mode === 'read'
          ? 'The statement ran. It was sent read-only, so it changed nothing.'
          : 'The statement ran; any changes it made were committed.',
      ];
    case 'rows':
    case 'write': {
      // A statement that returns nothing answers with no column, and a row of nothing for each.
      if (body.columns.length === 0 || body.rows.length === 0) return [NONE];
      if (rowsDropped === 0) return [];
      const more = rowsDropped.toLocaleString('en-US');
      const are = rowsDropped === 1 ? 'is' : 'are';
      const dropped = `Only the first 10,000 rows are shown; ${more} more ${are} not.`;
      return body.kind === 'write' ? [dropped, 'The write was saved.'] : [dropped];
    }
    default:
      return body satisfies never;
  }
}

/** Of a terminal, which ends a stream or is all there is of an answer. */
function closed(body: TerminalBody, deadline: string, rows: number): string[] {
  switch (body.kind) {
    case 'clean':
      return rows === 0 ? [NONE] : [];
    case 'reason':
      return [body.reason === 'deadline' ? deadline : REASONS[body.reason]];
    case 'error':
      return [coded(body.code, body.message, deadline)];
    default:
      return body satisfies never;
  }
}

function ended(result: RunResult, sent: Sent, rows: number): string[] {
  switch (result.kind) {
    case 'response':
      return answered(result.response.body, result.rowsDropped, sent.mode);
    case 'cut': {
      const limit = result.limit === 'rows' ? '10,000 rows' : '50 MiB';
      return [`Cut at ${limit}. There may be more rows.`, KEEPS];
    }
    case 'stream':
    case 'terminal': {
      const { body, effectiveDeadline } = result.end;
      return closed(body, limited(sent, effectiveDeadline?.timeoutMs), rows);
    }
    case 'refused': {
      const { code, message, partialPlan } = result.error;
      const said = coded(code, message, limited(sent, undefined));
      return partialPlan ? [said, PARTIAL] : [said];
    }
    case 'version-mismatch':
      return [VERSIONS];
    case 'failure':
      return [result.neverSent ? 'Nothing was sent. Reload the page.' : FAILURES[result.failure]];
    default:
      return result satisfies never;
  }
}

/**
 * Whether an end that is not `unknown` proves that nothing was changed: outside read mode it does
 * for a statement that was sent and did not answer with a stream, which only a read does.
 */
function undone(result: RunResult, { mode }: Sent): boolean {
  if (mode === 'read' || !['failed', 'stopped', 'deadline'].includes(result.state)) return false;
  if (result.kind === 'stream') return false;
  if (result.kind === 'version-mismatch' && result.source === 'terminal') return result.end.lone;
  return !(result.kind === 'failure' && result.neverSent);
}

/** The server's code for what it refused, where it gave one. */
function codeOf(result: RunResult): ErrorCode | undefined {
  if (result.kind === 'refused') return result.error.code;
  if (result.kind !== 'stream' && result.kind !== 'terminal') return;
  return result.end.body.kind === 'error' ? result.end.body.code : undefined;
}

/** `rows` is how many the page was given as the answer came; two ends can differ only in that. */
export function words(result: RunResult, sent: Sent, rows: number): Words {
  const saved = result.kind === 'response' && ['write', 'ddl'].includes(result.response.body.kind);
  const said = ended(result, sent, rows);
  if (sent.mode === 'read' && codeOf(result) === 'INVALID_QUERY') said.push(READ_REFUSES);
  if (rows > 0 && result.state !== 'complete' && result.state !== 'cut') {
    said.push('Rows may be missing.');
  }
  if (undone(result, sent)) said.push('No nodes, relationships or properties were changed.');
  if (result.state === 'unknown') {
    said.push(
      'This statement may or may not have changed data. Check the data before you run it again: a second run could write twice.',
    );
    // The client's own words say when the refusal may be of a second copy.
    if (result.text) said.push('The statement was refused or may already have run.');
  }
  // Only the server's own word says that a limit was reached.
  const late = result.state === 'deadline';
  // Not with a raised limit, where the user has already chosen to wait.
  const suggest = late && sent.mode !== 'read' && sent.deadlineMs === DEFAULT_DEADLINE_MS;
  if (late && sent.mode === 'read') said.push(NARROW);
  if (suggest) said.push(SUGGESTS);
  const early = result.state === 'failed' && rows > 0;
  const mark = saved ? 'Saved' : early ? 'Ended early' : MARKS[result.state];
  const dropped = result.kind === 'response' && result.rowsDropped > 0;
  // A statement that returns nothing has no table to lack a row.
  const body = dropped ? result.response.body : undefined;
  const partial = body !== undefined && 'columns' in body && body.columns.length > 0;
  return { mark, said, ...(partial && { partial: true }), ...(suggest && { suggest: true }) };
}

/** A time that was taken: "38 ms", and from a second on "1.8 s". */
export function took(ms: number): string {
  const whole = Math.round(ms);
  return whole < 1000 ? `${whole} ms` : `${(whole / 1000).toFixed(1)} s`;
}

/** The rows of a result as its second line counts them; nothing where there are none to count. */
export function counted(mark: Mark, count: number | undefined, said?: string): string {
  // A write and a plan have no rows to count, but a statement that found none has none.
  const rows = count ?? (mark === 'Complete' && said === NONE ? 0 : undefined);
  if (rows === undefined) return '';
  const all = `${rows.toLocaleString('en-US')} ${rows === 1 ? 'row' : 'rows'}`;
  if (mark === 'Running') return `${all} so far`;
  if (mark === 'Cut') return `first ${all}`;
  const short = mark === 'Stopped' || mark === 'Time limit reached' || mark === 'Ended early';
  return short ? `${all} arrived` : all;
}
