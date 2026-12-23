import { WireError } from './error.ts';
import { utf8Length } from './health.ts';

export type StatementMode = 'auto' | 'read' | 'write';

export type StatementRequest = { queryHandle: string; statement: string; mode: StatementMode };

/** The server's cap on a whole request body. */
const MAX_BYTES = 4 * 1024 * 1024;

/**
 * A request for a streamed answer, without parameters or a deadline, spelled as the canonical one.
 * What the server would refuse for its form or size is refused here.
 */
export function encodeRequest({ queryHandle, statement, mode }: StatementRequest): string {
  if (typeof queryHandle !== 'string' || !/^[A-Za-z0-9_-]{21}[AQgw]$/.test(queryHandle))
    throw new WireError('invalid-member');
  if (!['auto', 'read', 'write'].includes(mode)) throw new WireError('invalid-member');
  // Half of a surrogate pair would be written as an escape that the server cannot read.
  if (typeof statement !== 'string' || /\p{Surrogate}/u.test(statement)) {
    throw new WireError('invalid-member');
  }
  const body = JSON.stringify({
    query_handle: queryHandle,
    requested_deadline: null,
    statement,
    params: {},
    mode,
    framing: 'ndjson',
    format_version: 2,
  });
  if (utf8Length(body) > MAX_BYTES) throw new WireError('too-large');
  return body;
}
