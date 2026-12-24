/** What a card says of how a run ended. It says no more than is known. */
import type { RunResult } from '@grax/client';
import type { ErrorCode, TerminalReason } from '@grax/wire';

export interface Words {
  /** The end, by name. */
  mark: string;
  said: string[];
}

const NONE = 'The statement completed with no rows to show.';
const VERSIONS = 'This server and this page speak different wire versions. Reload the page.';

const MARKS: Record<RunResult['state'], string> = {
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
function coded(code: ErrorCode, message: string): string {
  if (code === 'CANCELLED') return REASONS.cancelled;
  if (code === 'DEADLINE_EXCEEDED') return REASONS.deadline;
  return `${message} (${code})`;
}

function ended(result: RunResult, rows: number): string[] {
  switch (result.kind) {
    case 'response': {
      const { body } = result.response;
      if (body.kind === 'committed') {
        return ['The statement committed. The server could not return its result details.'];
      }
      if (body.kind === 'ddl') return [`Index job ${body.jobId}: ${body.state}.`];
      if (body.kind !== 'plan') {
        // A statement that returns nothing answers with no column, and a row of nothing for each.
        if (body.columns.length === 0 || body.rows.length === 0) {
          return [NONE];
        }
        const said: string[] = [];
        if (result.rowsDropped > 0) {
          const more = result.rowsDropped.toLocaleString('en-US');
          const are = result.rowsDropped === 1 ? 'is' : 'are';
          said.push(`Only the first 10,000 rows are shown; ${more} more ${are} not.`);
          if (body.kind === 'write') said.push('The write was saved.');
        }
        return said;
      }
      return [
        body.plan.segments.some(({ profile }) => profile)
          ? 'The statement ran; any changes it made were committed.'
          : 'Plan only, nothing ran.',
      ];
    }
    case 'cut': {
      const limit = result.limit === 'rows' ? '10,000 rows' : '50 MiB';
      return [`Cut at ${limit}. There may be more rows.`];
    }
    case 'stream':
    case 'terminal': {
      const { body } = result.end;
      if (body.kind === 'clean') return rows === 0 ? [NONE] : [];
      return [body.kind === 'reason' ? REASONS[body.reason] : coded(body.code, body.message)];
    }
    case 'refused':
      return [coded(result.error.code, result.error.message)];
    case 'version-mismatch':
      return [VERSIONS];
    case 'failure':
      return [result.neverSent ? 'Nothing was sent. Reload the page.' : FAILURES[result.failure]];
    default:
      return result satisfies never;
  }
}

/** `rows` is how many the page was given as the answer came; two ends can differ only in that. */
export function words(result: RunResult, rows: number): Words {
  const saved = result.kind === 'response' && ['write', 'ddl'].includes(result.response.body.kind);
  const said = ended(result, rows);
  if (rows > 0 && result.state !== 'complete' && result.state !== 'cut') {
    said.push('Rows may be missing.');
  }
  // The server's own word that it stopped the statement: then it committed nothing.
  if (result.state === 'stopped' && (result.kind === 'terminal' || result.kind === 'refused')) {
    said.push('No nodes, relationships or properties were changed.');
  }
  if (result.state === 'unknown') {
    said.push(
      'This statement may or may not have changed data. Check the data before you run it again: a second run could write twice.',
    );
    // The client's own words say when the refusal may be of a second copy.
    if (result.text) said.push('The statement was refused or may already have run.');
  }
  return { mark: saved ? 'Saved' : MARKS[result.state], said };
}
