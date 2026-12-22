export type WireErrorKind =
  | 'syntax'
  | 'duplicate-key'
  | 'invalid-envelope'
  | 'unknown-tag'
  | 'invalid-int'
  | 'invalid-base64'
  | 'map-escape-required'
  | 'invalid-entity'
  | 'version-mismatch'
  | 'missing-member'
  | 'unknown-member'
  | 'invalid-member'
  | 'row-shape'
  | 'mixed-profile'
  | 'non-canonical-message'
  | 'missing-header'
  | 'duplicate-header'
  | 'missing-terminal'
  | 'trailing-record'
  | 'invalid-metadata'
  | 'nesting-too-deep'
  | 'too-large';

/** Text that is refused: not a canonical document of the supported version. */
export class WireError extends Error {
  override readonly name = 'WireError';
  readonly kind: WireErrorKind;

  constructor(kind: WireErrorKind) {
    super(`wire: ${kind}`);
    this.kind = kind;
  }
}
