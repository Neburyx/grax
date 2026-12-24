/** Asks the server to cancel a statement, and reads of the answer only its wire version. */
import {
  decodeCancelResponse,
  decodeErrorResponse,
  encodeCancelRequest,
  WireError,
} from '@grax/wire';
import type { Released } from './protocol.ts';

/** The most bytes read of the answer. */
export const MAX_CANCEL_ANSWER = 1 << 16;

const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

/** The text of a body, or `undefined` for one over the bound, of which no more is asked for. */
async function textWithin(body: ReadableStream<Uint8Array>): Promise<string | undefined> {
  const reader = body.getReader();
  const all = new Uint8Array(MAX_CANCEL_ANSWER);
  let length = 0;
  try {
    for (;;) {
      const piece = await reader.read();
      if (piece.done) return decoder.decode(all.subarray(0, length));
      if (length + piece.value.length > MAX_CANCEL_ANSWER) {
        await reader.cancel();
        return;
      }
      all.set(piece.value, length);
      length += piece.value.length;
    }
  } finally {
    reader.releaseLock();
  }
}

/**
 * Sends one cancel request and settles when its fetch and body have. It never rejects: whatever
 * else comes of it changes nothing.
 */
export async function cancel(
  queryHandle: string,
  signal: AbortSignal,
): Promise<Released['cancel']> {
  try {
    const response = await fetch('/query/cancel', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: encodeCancelRequest(queryHandle),
      cache: 'no-store',
      redirect: 'error',
      signal,
    });
    const text = response.body ? await textWithin(response.body) : undefined;
    if (text === undefined) return;
    if (response.status === 200) decodeCancelResponse(text);
    else if (decodeErrorResponse(text).code === 'UNSUPPORTED_VERSION') return 'version-mismatch';
  } catch (error) {
    if (error instanceof WireError && error.kind === 'version-mismatch') return 'version-mismatch';
  }
}
