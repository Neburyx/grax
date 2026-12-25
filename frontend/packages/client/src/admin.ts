/** The admin calls: indexes, index jobs, health and metrics. Each sends one bounded request. */
import {
  decodeErrorResponse,
  decodeHealth,
  decodeIndexJob,
  decodeIndexList,
  decodeResponse,
  type ErrorCode,
  type ErrorResponse,
  encodeIndexDdlRequest,
  type Health,
  type IndexDescriptor,
  type IndexJob,
  type IndexJobState,
  WireError,
} from '@grax/wire';
import { classify } from './outcome.ts';

/** The most bytes read of the answer to a list of indexes or to a job, whatever its status. */
export const MAX_INDEX_ANSWER = 1 << 22;
/** The same for health and for a change. */
export const MAX_SMALL_ANSWER = 1 << 16;
/** The same for the metrics text. */
export const MAX_METRICS_ANSWER = 1 << 20;
/** The answer and its body are waited for this long, together. */
export const ADMIN_READ_DEADLINE_MS = 10_000;
export const ADMIN_CHANGE_DEADLINE_MS = 35_000;

type Why = 'network' | 'refused' | 'malformed' | 'too-large' | 'overdue' | 'aborted';
type Failed = { kind: 'failed'; failure: Why };

export type AdminRead<T> = ({ kind: 'read' } & T) | { kind: 'version-mismatch' } | Failed;
export type IndexListRead = AdminRead<{ indexes: IndexDescriptor[] }>;
export type IndexJobRead = AdminRead<{ job: IndexJob }> | { kind: 'unknown-job' };
export type HealthRead = AdminRead<{ health: Health }>;
export type MetricsTextRead = AdminRead<{ text: string }>;

/**
 * What became of a create or a drop.
 *
 * `refused`: the copy that was answered changed nothing; the browser may have sent an earlier one,
 * so read the list before saying that the change failed.
 *
 * `unknown`: it may have been changed, or may still be; one list read after the limit is not final.
 * The same holds of `version-mismatch`, which is told apart for what the page does about it.
 */
export type IndexChange =
  | {
      kind: 'accepted';
      jobId: number;
      indexId: number;
      generation: number;
      state: IndexJobState;
    }
  | { kind: 'committed' }
  | { kind: 'refused'; code: ErrorCode }
  | { kind: 'unknown' }
  | { kind: 'version-mismatch' }
  /** Not a name that an index can have: nothing was sent. */
  | { kind: 'invalid-name' };

type Path = '/indexes' | '/health' | '/metrics' | `/index-jobs/${number}`;

interface Request {
  path: Path;
  method: 'GET' | 'POST' | 'DELETE';
  /** A JSON document. */
  body?: string;
  bound: number;
  deadlineMs: number;
  signal?: AbortSignal | undefined;
}

type Answer = { kind: 'answered'; status: number; text: string } | Failed;

const failed = (failure: Why): Failed => ({ kind: 'failed', failure });

const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

/** The bytes of a body, or `undefined` for one over the bound, of which no more is asked for. */
async function bytesWithin(
  body: ReadableStream<Uint8Array>,
  bound: number,
): Promise<Uint8Array | undefined> {
  const reader = body.getReader();
  const pieces: Uint8Array[] = [];
  let length = 0;
  try {
    for (;;) {
      const piece = await reader.read();
      if (piece.done) break;
      length += piece.value.length;
      if (length > bound) {
        // Not waited for: the answer is already refused, however the cancel ends.
        void reader.cancel().catch(() => {});
        return;
      }
      pieces.push(piece.value);
    }
  } finally {
    reader.releaseLock();
  }
  const all = new Uint8Array(length);
  let at = 0;
  for (const piece of pieces) {
    all.set(piece, at);
    at += piece.length;
  }
  return all;
}

/** Sends one request, once. It never rejects. */
async function request(of: Request): Promise<Answer> {
  const { path, method, body, bound, signal } = of;
  if (signal?.aborted) return failed('aborted');
  const deadline = new AbortController();
  const timer = setTimeout(() => deadline.abort(), of.deadlineMs);
  let answer: Answer;
  try {
    const response = await fetch(path, {
      method,
      ...(body === undefined ? {} : { headers: { 'Content-Type': 'application/json' }, body }),
      credentials: 'omit',
      cache: 'no-store',
      redirect: 'error',
      signal: signal ? AbortSignal.any([signal, deadline.signal]) : deadline.signal,
    });
    const bytes = response.body ? await bytesWithin(response.body, bound) : new Uint8Array();
    if (!bytes) answer = failed('too-large');
    else {
      try {
        answer = { kind: 'answered', status: response.status, text: decoder.decode(bytes) };
      } catch {
        answer = failed('malformed');
      }
    }
  } catch {
    answer = failed(deadline.signal.aborted ? 'overdue' : 'network');
  } finally {
    clearTimeout(timer);
  }
  return signal?.aborted ? failed('aborted') : answer;
}

const otherVersion = (error: unknown) =>
  error instanceof WireError && error.kind === 'version-mismatch';

/** One `GET`, its 200 given to `decode` and any other status read as an error document. */
async function read<T>(
  path: Path,
  bound: number,
  signal: AbortSignal | undefined,
  decode: (text: string) => T,
): Promise<AdminRead<T> | { kind: 'unknown-job' }> {
  const answer = await request({
    path,
    method: 'GET',
    bound,
    deadlineMs: ADMIN_READ_DEADLINE_MS,
    signal,
  });
  if (answer.kind === 'failed') return answer;
  const { status, text } = answer;
  try {
    if (status === 200) return { kind: 'read', ...decode(text) };
    const { code } = decodeErrorResponse(text);
    if (code === 'UNSUPPORTED_VERSION') return { kind: 'version-mismatch' };
    return code === 'INDEX_JOB_NOT_FOUND' ? { kind: 'unknown-job' } : failed('refused');
  } catch (error) {
    if (otherVersion(error)) return { kind: 'version-mismatch' };
    return failed(status === 200 ? 'malformed' : 'refused');
  }
}

/** Only a job can be unknown: anywhere else that code is one more refusal. */
const known = <T>(result: AdminRead<T> | { kind: 'unknown-job' }): AdminRead<T> =>
  result.kind === 'unknown-job' ? failed('refused') : result;

export async function listIndexes(signal?: AbortSignal): Promise<IndexListRead> {
  const decode = (text: string) => ({ indexes: decodeIndexList(text) });
  return known(await read('/indexes', MAX_INDEX_ANSWER, signal, decode));
}

export function readIndexJob(id: number, signal?: AbortSignal): Promise<IndexJobRead> {
  const decode = (text: string) => ({ job: decodeIndexJob(text) });
  return read(`/index-jobs/${id}`, MAX_INDEX_ANSWER, signal, decode);
}

export async function readHealth(signal?: AbortSignal): Promise<HealthRead> {
  const decode = (text: string) => ({ health: decodeHealth(text) });
  return known(await read('/health', MAX_SMALL_ANSWER, signal, decode));
}

/** The text as it came: it carries no wire version, and is not judged here. */
export async function readMetricsText(signal?: AbortSignal): Promise<MetricsTextRead> {
  const decode = (text: string) => ({ text });
  return known(await read('/metrics', MAX_METRICS_ANSWER, signal, decode));
}

/**
 * An error document proves that nothing was changed only where its code is definite for a write, or
 * says that the request itself was not taken.
 */
function refusal(status: number, error: ErrorResponse): IndexChange {
  const { code } = error;
  if (code === 'UNSUPPORTED_VERSION') return { kind: 'version-mismatch' };
  const { state } = classify('write', { kind: 'refused', error, status });
  return code === 'INVALID_ARGUMENT' || state !== 'unknown'
    ? { kind: 'refused', code }
    : { kind: 'unknown' };
}

function judged(status: number, text: string): IndexChange {
  try {
    if (status !== 200 && status !== 202) return refusal(status, decodeErrorResponse(text));
    const { body } = decodeResponse(text);
    if (status === 202 && body.kind === 'ddl') {
      const { jobId, indexId, generation, state } = body;
      return { kind: 'accepted', jobId, indexId, generation, state };
    }
    return status === 200 && body.kind === 'committed'
      ? { kind: 'committed' }
      : { kind: 'unknown' };
  } catch (error) {
    return otherVersion(error) ? { kind: 'version-mismatch' } : { kind: 'unknown' };
  }
}

/** Takes no signal: once sent, a change is waited for. */
async function change(
  method: 'POST' | 'DELETE',
  label: string,
  property: string,
): Promise<IndexChange> {
  let body: string;
  try {
    body = encodeIndexDdlRequest({ label, property });
  } catch {
    return { kind: 'invalid-name' };
  }
  const answer = await request({
    path: '/indexes',
    method,
    body,
    bound: MAX_SMALL_ANSWER,
    deadlineMs: ADMIN_CHANGE_DEADLINE_MS,
  });
  return answer.kind === 'failed' ? { kind: 'unknown' } : judged(answer.status, answer.text);
}

export function createIndex(label: string, property: string): Promise<IndexChange> {
  return change('POST', label, property);
}

export function dropIndex(label: string, property: string): Promise<IndexChange> {
  return change('DELETE', label, property);
}
