import {
  checkVersion,
  itemsOf,
  known,
  member,
  objectOf,
  only,
  stringIn,
  U32_MAX,
  U64_MAX,
  unsigned,
  versioned,
} from './document.ts';
import { WireError } from './error.ts';
import type { Node } from './reader.ts';

export const SERVICE_STATES = ['running', 'draining', 'stopping', 'stopped', 'failed'] as const;

export const STORAGE_HEALTH_STATES = [
  'healthy',
  'stalled',
  'unknown',
  'write_unavailable',
  'failed',
] as const;
export const MEMORY_PRESSURES = ['clear', 'pressured', 'unknown'] as const;

export const READINESS_STATES = ['ready', 'degraded', 'not_ready'] as const;
/** Most severe first: a list of reasons is in this order. */
export const READINESS_REASONS = [
  'lifecycle_failed',
  'stopped',
  'stopping',
  'draining',
  'storage_failed',
  'write_unavailable',
  'write_check_failing',
  'read_check_failing',
  'storage_unknown',
  'maintenance',
  'writer_stopped',
  'scheduler_stopped',
  'stalled',
  'memory_pressure',
  'scheduler_failing',
] as const;
export const CONDITIONS_OBSERVED = ['absent', 'unknown'] as const;

const LIMITS = {
  entries: 64,
  idBytes: 128,
  metadataEntries: 8,
  keyBytes: 64,
  valueBytes: 256,
  identityBytes: 64,
};

export type Capability = { id: string; metadata: Map<string, string> };

export type StorageHealthState = (typeof STORAGE_HEALTH_STATES)[number];

/** `state` is what the server acts on; the rest is what its last poll read, if one has ended. */
export type StorageHealth = {
  state: StorageHealthState;
  observedState?: StorageHealthState;
  observedAgeMs?: bigint;
  backgroundErrors?: bigint;
};

export type ReadinessReason = (typeof READINESS_REASONS)[number];

/** A condition that is no longer seen but has not yet been clear for long enough. */
export type ReadinessHold = {
  reason: ReadinessReason;
  conditionObserved: (typeof CONDITIONS_OBSERVED)[number];
  remainingMs: bigint;
};

export type Readiness = Pick<Health, 'readiness' | 'reasons' | 'holds' | 'generation'>;

export type Health = {
  state: (typeof SERVICE_STATES)[number];
  activeReads: bigint;
  activeWrites: bigint;
  readQueueDepth: bigint;
  reservedBytes: bigint;
  schedulerId: bigint;
  configFingerprint: bigint;
  capabilities: Capability[];
  storageEngine: string;
  schemaVersion: bigint;
  buildVersion: string;
  storageHealth: StorageHealth;
  memoryPressure: (typeof MEMORY_PRESSURES)[number];
  readiness: (typeof READINESS_STATES)[number];
  reasons: ReadinessReason[];
  /** Within one run of the server, answers of one generation say the same; a restart starts again. */
  generation: bigint;
  /** In the order of `reasons`; a reason without an entry is active or could not be read. */
  holds: ReadinessHold[];
};

const refuse = () => new WireError('invalid-metadata');

export function utf8Length(text: string): number {
  let bytes = 0;
  for (const char of text) {
    const point = char.codePointAt(0) ?? 0;
    bytes += point < 0x80 ? 1 : point < 0x800 ? 2 : point < 0x10000 ? 3 : 4;
  }
  return bytes;
}

/**
 * The bounded strings under `reserved`, as capability metadata and cancel control hold them. The
 * object around it is open: members beside `reserved` are not read.
 */
export function reservedBeside(text: string, node: Node): Map<string, string> {
  const reserved = objectOf(text, member(objectOf(text, node), 'reserved'));
  if (reserved.size > LIMITS.metadataEntries) throw refuse();
  const entries = new Map<string, string>();
  for (const [key, value] of reserved) {
    if (value.kind !== 'string') throw refuse();
    const string = stringIn(text, value);
    if (utf8Length(key) > LIMITS.keyBytes || utf8Length(string) > LIMITS.valueBytes) throw refuse();
    entries.set(key, string);
  }
  return entries;
}

function capabilityOf(text: string, node: Node): Capability {
  const members = only(objectOf(text, node), 'id', 'metadata');
  const id = stringIn(text, member(members, 'id'));
  if (!/^[A-Za-z0-9._-]+$/.test(id) || id.length > LIMITS.idBytes) throw refuse();
  return { id, metadata: reservedBeside(text, member(members, 'metadata')) };
}

/** The entries of an advertisement whose version has been judged; ids strictly ascend. */
function entriesOf(text: string, node: Node): Capability[] {
  const items = itemsOf(node);
  // Counted before any entry is looked at.
  if (items.length > LIMITS.entries) throw refuse();
  const entries = items.map((each) => capabilityOf(text, each));
  if (entries.some(({ id }, at) => at > 0 && id <= (entries[at - 1]?.id ?? ''))) throw refuse();
  return entries;
}

export function decodeCapabilities(text: string): Capability[] {
  return entriesOf(text, member(versioned(text, 'entries'), 'entries'));
}

/** The advertisement inside another document; it carries and is judged by its own version. */
function nestedCapabilities(text: string, node: Node): Capability[] {
  checkVersion(text, node);
  const members = only(objectOf(text, node), 'format_version', 'entries');
  return entriesOf(text, member(members, 'entries'));
}

function storageHealthOf(text: string, node: Node): StorageHealth {
  const members = only(
    objectOf(text, node),
    'state',
    'observed_state',
    'observed_age_ms',
    'background_errors',
  );
  const stateOf = (each: Node) => known(text, each, STORAGE_HEALTH_STATES);
  const u64 = (each: Node) => unsigned(text, each, U64_MAX);
  const health: StorageHealth = { state: stateOf(member(members, 'state')) };
  const observed = members.get('observed_state');
  const age = members.get('observed_age_ms');
  const errors = members.get('background_errors');
  if (observed) health.observedState = stateOf(observed);
  if (age) health.observedAgeMs = u64(age);
  if (errors) health.backgroundErrors = u64(errors);
  // The state and its age come together, and the count only with them.
  if (!observed !== !age || (errors && !observed)) throw refuse();
  return health;
}

/** The answer and its reasons; the reasons are in order, none twice, and give the answer. */
function verdictOf(text: string, answer: Node, list: Node) {
  const readiness = known(text, answer, READINESS_STATES);
  const reasons = itemsOf(list).map((each) => known(text, each, READINESS_REASONS));
  const ranks = reasons.map((reason) => READINESS_REASONS.indexOf(reason));
  if (ranks.some((rank, at) => at > 0 && rank <= (ranks[at - 1] ?? -1))) throw refuse();
  const degraded = reasons.length === 1 && reasons[0] === 'scheduler_failing';
  const given = reasons.length === 0 ? 'ready' : degraded ? 'degraded' : 'not_ready';
  if (readiness !== given) throw refuse();
  return { readiness, reasons };
}

/** Each of a listed reason that can be held, in the order of the reasons, with time left. */
function holdsOf(text: string, node: Node, listed: ReadinessReason[]): ReadinessHold[] {
  let after = -1;
  return itemsOf(node).map((each) => {
    const members = only(objectOf(text, each), 'reason', 'condition_observed', 'remaining_ms');
    const reason = known(text, member(members, 'reason'), READINESS_REASONS);
    const observed = member(members, 'condition_observed');
    const conditionObserved = known(text, observed, CONDITIONS_OBSERVED);
    const remainingMs = unsigned(text, member(members, 'remaining_ms'), U64_MAX);
    const at = listed.indexOf(reason);
    const held = reason === 'stalled' || reason === 'memory_pressure';
    if (!held || at <= after || remainingMs === 0n) throw refuse();
    after = at;
    return { reason, conditionObserved, remainingMs };
  });
}

/** The `GET /ready` document: the readiness members of `Health`, each required. */
export function decodeReadiness(text: string): Readiness {
  const members = versioned(text, 'readiness', 'reasons', 'holds', 'generation');
  const verdict = verdictOf(text, member(members, 'readiness'), member(members, 'reasons'));
  const generation = unsigned(text, member(members, 'generation'), U64_MAX);
  const holds = holdsOf(text, member(members, 'holds'), verdict.reasons);
  return { ...verdict, holds, generation };
}

export function decodeHealth(text: string): Health {
  const members = versioned(
    text,
    'state',
    'active_reads',
    'active_writes',
    'read_queue_depth',
    'reserved_bytes',
    'scheduler_id',
    'config_fingerprint',
    'capabilities',
    'storage_engine',
    'schema_version',
    'build_version',
    'storage_health',
    'memory_pressure',
    'readiness',
    'reasons',
    'generation',
    'holds',
  );
  const u64 = (name: string) => unsigned(text, member(members, name), U64_MAX);
  // Before the health fields, so that a newer advertisement is reported as such whatever they hold.
  const nested = members.get('capabilities');
  // Absent is an empty advertisement; `null` is not.
  const capabilities = nested ? nestedCapabilities(text, nested) : [];
  // Neither an empty string nor a zero is a value: the protobuf form cannot tell it from absence.
  const identity = (name: string) => {
    const value = stringIn(text, member(members, name));
    if (value === '' || utf8Length(value) > LIMITS.identityBytes) throw refuse();
    return value;
  };
  const schemaVersion = () => {
    const value = unsigned(text, member(members, 'schema_version'), U32_MAX);
    if (value === 0n) throw refuse();
    return value;
  };
  const answered = {
    state: known(text, member(members, 'state'), SERVICE_STATES),
    activeReads: u64('active_reads'),
    activeWrites: u64('active_writes'),
    readQueueDepth: u64('read_queue_depth'),
    reservedBytes: u64('reserved_bytes'),
    schedulerId: u64('scheduler_id'),
    configFingerprint: u64('config_fingerprint'),
    capabilities,
    storageEngine: identity('storage_engine'),
    schemaVersion: schemaVersion(),
    buildVersion: identity('build_version'),
    storageHealth: storageHealthOf(text, member(members, 'storage_health')),
    memoryPressure: known(text, member(members, 'memory_pressure'), MEMORY_PRESSURES),
    ...verdictOf(text, member(members, 'readiness'), member(members, 'reasons')),
    generation: u64('generation'),
  };
  return { ...answered, holds: holdsOf(text, member(members, 'holds'), answered.reasons) };
}
