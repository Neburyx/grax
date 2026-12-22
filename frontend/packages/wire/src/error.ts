export type WireErrorKind =
  | 'syntax'
  | 'duplicate-key'
  | 'invalid-envelope'
  | 'unknown-tag'
  | 'invalid-int'
  | 'invalid-base64'
  | 'map-escape-required'
  | 'invalid-entity'
  | 'nesting-too-deep'
  | 'too-large';

/** Text that is not a canonical wire document. */
export class WireError extends Error {
  override readonly name = 'WireError';
  readonly kind: WireErrorKind;

  constructor(kind: WireErrorKind) {
    super(`wire: ${kind}`);
    this.kind = kind;
  }
}
