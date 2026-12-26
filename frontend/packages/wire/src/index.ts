export {
  decodeIndexDdlRequest,
  decodeIndexJob,
  decodeIndexList,
  decodeSchema,
  type IndexDdlRequest,
  type IndexDescriptor,
  type IndexJob,
  type Schema,
} from './admin.ts';
export { type Cell, decodeCell } from './cells.ts';
export { ERROR_CODES, type ErrorCode } from './codes.ts';
export {
  type CancelRequest,
  decodeCancelRequest,
  decodeCancelResponse,
  decodeDeadline,
  decodeErrorResponse,
  decodeQueryHandle,
  decodeRequestedDeadline,
  type ErrorResponse,
} from './control.ts';
export { WireError, type WireErrorKind } from './error.ts';
export {
  type Capability,
  decodeCapabilities,
  decodeHealth,
  decodeReadiness,
  type Health,
  type Readiness,
} from './health.ts';
export type { Plan, PlanNode, PlanProfile } from './plan.ts';
export {
  encodeCancelRequest,
  encodeCell,
  encodeIndexDdlRequest,
  encodeRequest,
  encodeRequestedDeadline,
  type StatementMode,
  type StatementRequest,
} from './request.ts';
export { decodeParams, decodeRequest } from './request-decode.ts';
export {
  decodeResponse,
  type EffectiveDeadline,
  type IndexJobState,
  type ResponseBody,
  type WireResponse,
} from './response.ts';
export { type AnswerShape, probeShape } from './shape.ts';
export { createStreamFold, decodeRecord, type StreamEnd, type StreamRecord } from './stream.ts';
export {
  decodeTerminal,
  TERMINAL_REASONS,
  type Terminal,
  type TerminalBody,
  type TerminalReason,
} from './terminal.ts';

const ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';

/** A query handle is 16 bytes in unpadded base64url. */
export function encodeQueryHandle(bytes: Uint8Array): string {
  if (bytes.length !== 16) throw new RangeError('a query handle is 16 bytes');
  let text = '';
  let pending = 0;
  let bits = 0;
  for (const byte of bytes) {
    pending = ((pending << 8) | byte) & 0xffff;
    bits += 8;
    while (bits >= 6) {
      bits -= 6;
      text += ALPHABET[(pending >> bits) & 63];
    }
  }
  return text + ALPHABET[(pending << (6 - bits)) & 63];
}
