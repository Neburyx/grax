import type { ErrorCode } from './codes.ts';
import { member, objectOf, only, U64_MAX, unsigned, versioned } from './document.ts';
import { reservedBeside } from './health.ts';
import { type Plan, planOf } from './plan.ts';
import { readDocument } from './reader.ts';
import { deadlineOf, type EffectiveDeadline, handleOf } from './response.ts';
import { failureOf } from './terminal.ts';

/** A request the server refused or failed before it answered in any other shape. */
export type ErrorResponse = {
  code: ErrorCode;
  message: string;
  /** What was profiled before the failure; it is not a result. */
  partialPlan: Plan | null;
};

export type CancelRequest = { handle: string; reserved: Map<string, string> };

export function decodeErrorResponse(text: string): ErrorResponse {
  const members = versioned(text, 'code', 'message', 'partial_plan');
  const plan = members.get('partial_plan');
  return { ...failureOf(text, members), partialPlan: plan ? planOf(text, plan) : null };
}

export function decodeCancelRequest(text: string): CancelRequest {
  const members = versioned(text, 'handle', 'control');
  const handle = handleOf(text, member(members, 'handle'));
  const control = members.get('control');
  const reserved = control ? reservedBeside(text, control) : new Map<string, string>();
  return { handle, reserved };
}

/** The acknowledgement that cancellation was asked for; it says nothing else. */
export function decodeCancelResponse(text: string): void {
  versioned(text);
}

export function decodeDeadline(text: string): EffectiveDeadline {
  return deadlineOf(text, readDocument(text));
}

export function decodeRequestedDeadline(text: string): { timeoutMs: bigint } {
  const members = only(objectOf(text, readDocument(text)), 'timeout_ms');
  return { timeoutMs: unsigned(text, member(members, 'timeout_ms'), U64_MAX) };
}

export function decodeQueryHandle(text: string): string {
  return handleOf(text, readDocument(text));
}
