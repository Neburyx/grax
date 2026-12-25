// Each code the server can report, with the only message it sends for it.
const PUBLIC = [
  ['SYNTAX_ERROR', 'The statement is not valid.'],
  ['UNSUPPORTED_STATEMENT', 'The statement uses an unsupported feature.'],
  ['UNSUPPORTED_VERSION', 'The wire format version is not supported.'],
  ['RESOURCE_LIMIT', 'The operation exceeded a configured resource limit.'],
  ['UNDEFINED_VARIABLE', 'The statement references an undefined variable.'],
  ['UNKNOWN_FUNCTION', 'The statement references an unknown function.'],
  ['INVALID_QUERY', 'The query is not valid for this operation.'],
  ['UNKNOWN_PARAMETER', 'A required query parameter was not provided.'],
  ['INVALID_ARGUMENT', 'The operation received an invalid argument.'],
  ['TYPE_ERROR', 'The operation encountered an incompatible value type.'],
  ['DDL_REQUIRES_AUTO_COMMIT', 'Index DDL requires auto-commit.'],
  ['REQUEST_TOO_LARGE', 'The request exceeds the configured size limit.'],
  ['WRITE_TOO_LARGE', 'The write exceeds the configured transaction limits.'],
  ['ARITHMETIC_OVERFLOW', 'Checked arithmetic overflowed.'],
  ['CAPACITY_ERROR', 'A persistent identifier or counter reached capacity.'],
  ['CANCELLED', 'The operation was cancelled before it took effect.'],
  ['DEADLINE_EXCEEDED', 'The operation deadline expired before commit.'],
  ['BUSY', 'The database is busy; try again later.'],
  ['DATABASE_BUSY', 'The database is already open by another owner.'],
  ['SCHEDULER_ALREADY_RUNNING', 'Index maintenance is already running.'],
  ['SCHEDULER_PANICKED', 'Index maintenance stopped unexpectedly.'],
  ['ALREADY_SERVING', 'A serving session is already active for this database.'],
  ['INVALID_CONFIGURATION', 'The database configuration is invalid.'],
  ['UNSUPPORTED_FILE', 'The database file layout is unsupported.'],
  ['MIGRATION_REQUIRED', 'The database requires an explicit migration.'],
  ['IO_ERROR', 'The storage operation failed.'],
  ['CODEC_ERROR', 'Stored data could not be encoded or decoded.'],
  ['CORRUPTION', 'The database contains invalid or corrupted data.'],
  ['NODE_NOT_FOUND', 'The requested node does not exist.'],
  ['EDGE_NOT_FOUND', 'The requested edge does not exist.'],
  ['MISSING_ENDPOINT', 'A relationship endpoint does not exist.'],
  ['NODE_HAS_EDGES', 'The node still has relationships; use detach delete.'],
  ['INDEX_ENCODING_ERROR', 'An indexed value cannot be encoded.'],
  ['INDEX_ALREADY_EXISTS', 'The index already exists.'],
  ['INDEX_NOT_FOUND', 'The requested index does not exist.'],
  ['INDEX_JOB_NOT_FOUND', 'The requested index job does not exist.'],
  ['INTERNAL_ERROR', 'An internal error occurred.'],
  ['RESPONSE_BUFFER_OVERFLOW', 'The response exceeded the maximum buffered size.'],
  [
    'SCHEDULER_STOPPED',
    "The database's index scheduler has stopped; reopen the database to restart serving.",
  ],
  ['STORAGE_UNAVAILABLE', 'The store cannot accept writes. This request was not applied.'],
  ['NOT_PERMITTED', 'This request is not permitted.'],
  ['OUTCOME_UNKNOWN', 'The outcome of the change is unknown. Check before repeating it.'],
] as const;

export type ErrorCode = (typeof PUBLIC)[number][0];

export const ERROR_CODES: readonly ErrorCode[] = PUBLIC.map(([code]) => code);

export const PUBLIC_MESSAGES: ReadonlyMap<ErrorCode, string> = new Map(PUBLIC);
