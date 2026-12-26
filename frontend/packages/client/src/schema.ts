/** One read of the schema, made on the page: bounded in bytes, in names and in time. */
import { decodeErrorResponse, decodeSchema, type Schema, WireError } from '@grax/wire';

/** The most bytes read of an answer, whatever its status. */
export const MAX_SCHEMA_ANSWER = 1 << 22;
/** The most names taken, over the three lists together, counted as they are sent. */
export const MAX_SCHEMA_NAMES = 50_000;
/** The answer and its body are waited for this long, together. */
export const SCHEMA_DEADLINE_MS = 10_000;

export type SchemaRead =
  | { kind: 'read'; schema: Schema }
  | { kind: 'version-mismatch' }
  | {
      kind: 'failed';
      failure: 'network' | 'refused' | 'malformed' | 'too-large' | 'overdue' | 'aborted';
    };

type Why = Extract<SchemaRead, { kind: 'failed' }>['failure'];

const failed = (failure: Why): SchemaRead => ({ kind: 'failed', failure });

const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

/** The bytes of a body, or `undefined` for one over the bound, of which no more is asked for. */
async function bytesWithin(body: ReadableStream<Uint8Array>): Promise<Uint8Array | undefined> {
  const reader = body.getReader();
  const all = new Uint8Array(MAX_SCHEMA_ANSWER);
  let length = 0;
  try {
    for (;;) {
      const piece = await reader.read();
      if (piece.done) return all.subarray(0, length);
      if (length + piece.value.length > MAX_SCHEMA_ANSWER) {
        // Not waited for: the answer is already refused, however the cancel ends.
        void reader.cancel().catch(() => {});
        return;
      }
      all.set(piece.value, length);
      length += piece.value.length;
    }
  } finally {
    reader.releaseLock();
  }
}

/** What a whole answer says. A name is data: it is kept as it is, once in its list. */
function judged(status: number, bytes: Uint8Array): SchemaRead {
  try {
    const text = decoder.decode(bytes);
    if (status !== 200) {
      const { code } = decodeErrorResponse(text);
      return code === 'UNSUPPORTED_VERSION' ? { kind: 'version-mismatch' } : failed('refused');
    }
    const { labels, relationshipTypes, propertyKeys } = decodeSchema(text);
    const names = labels.length + relationshipTypes.length + propertyKeys.length;
    if (names > MAX_SCHEMA_NAMES) return failed('too-large');
    const once = (list: string[]) => [...new Set(list)];
    const schema = {
      labels: once(labels),
      relationshipTypes: once(relationshipTypes),
      propertyKeys: once(propertyKeys),
    };
    return { kind: 'read', schema };
  } catch (error) {
    if (error instanceof WireError && error.kind === 'version-mismatch') {
      return { kind: 'version-mismatch' };
    }
    return failed(status === 200 ? 'malformed' : 'refused');
  }
}

/** One `GET /schema`. It never rejects, and a failure holds nothing of the answer. */
export async function readSchema(signal?: AbortSignal): Promise<SchemaRead> {
  if (signal?.aborted) return failed('aborted');
  const deadline = new AbortController();
  const timer = setTimeout(() => deadline.abort(), SCHEMA_DEADLINE_MS);
  let result: SchemaRead;
  try {
    const response = await fetch('/schema', {
      cache: 'no-store',
      redirect: 'error',
      signal: signal ? AbortSignal.any([signal, deadline.signal]) : deadline.signal,
    });
    const bytes = response.body ? await bytesWithin(response.body) : new Uint8Array();
    result = bytes ? judged(response.status, bytes) : failed('too-large');
  } catch {
    result = failed('network');
  } finally {
    clearTimeout(timer);
  }
  if (signal?.aborted) return failed('aborted');
  return deadline.signal.aborted ? failed('overdue') : result;
}
