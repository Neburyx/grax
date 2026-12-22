import type { Members } from './cells.ts';
import { ERROR_CODES, type ErrorCode, PUBLIC_MESSAGES } from './codes.ts';
import { checkVersion, member, objectOf, only, stringIn, U64_MAX, unsigned } from './document.ts';
import { WireError } from './error.ts';
import { type Node, readDocument } from './reader.ts';
import { type Metadata, metadataOf } from './response.ts';

/** Why the server ended a statement early without an error. */
export const TERMINAL_REASONS = [
  'deadline',
  'cancelled',
  'disconnect',
  'administrative_termination',
  'commit_critical',
] as const;

export type TerminalReason = (typeof TERMINAL_REASONS)[number];

export type TerminalBody =
  | { kind: 'clean'; rowsReturned: bigint }
  | { kind: 'reason'; reason: TerminalReason; rowsReturned: bigint }
  /** It says nothing about the rows that came before it. */
  | { kind: 'error'; code: ErrorCode; message: string };

/** How an admitted statement ended. */
export type Terminal = Metadata & { body: TerminalBody };

/** A name from a closed list, written as a string. */
function known<T extends string>(text: string, node: Node, names: readonly T[]): T {
  const written = stringIn(text, node);
  const name = names.find((each) => each === written);
  if (name === undefined) throw new WireError('invalid-member');
  return name;
}

/** A server's error: a known code with its public message, so no other text passes for it. */
function failureOf(text: string, members: Members) {
  const code = known(text, member(members, 'code'), ERROR_CODES);
  const message = stringIn(text, member(members, 'message'));
  if (message !== PUBLIC_MESSAGES.get(code)) throw new WireError('non-canonical-message');
  return { code, message };
}

function rowsReturned(text: string, members: Members): bigint {
  const stats = only(objectOf(text, member(members, 'stats')), 'rows_returned');
  return unsigned(text, member(stats, 'rows_returned'), U64_MAX);
}

function bodyOf(text: string, node: Node): TerminalBody {
  const members = objectOf(text, node);
  const kind = known(text, member(members, 'kind'), ['clean', 'error', 'reason']);
  switch (kind) {
    case 'clean':
      only(members, 'kind', 'stats');
      return { kind, rowsReturned: rowsReturned(text, members) };
    case 'reason':
      only(members, 'kind', 'reason', 'stats');
      return {
        kind,
        reason: known(text, member(members, 'reason'), TERMINAL_REASONS),
        rowsReturned: rowsReturned(text, members),
      };
    case 'error':
      only(members, 'kind', 'code', 'message');
      return { kind, ...failureOf(text, members) };
  }
}

/** The members of a terminal envelope whose version has been checked; `extra` names one more. */
export function terminalOf(text: string, members: Members, ...extra: string[]): Terminal {
  only(members, 'format_version', 'handle', 'effective_deadline', 'body', ...extra);
  return { ...metadataOf(text, members), body: bodyOf(text, member(members, 'body')) };
}

/** Decodes a terminal that is a document of its own, strictly. */
export function decodeTerminal(text: string): Terminal {
  const root = readDocument(text);
  checkVersion(text, root);
  return terminalOf(text, objectOf(text, root));
}
