import {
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
import { type IndexJobState, JOB_STATES } from './response.ts';

export const JOB_KINDS = ['create', 'drop'] as const;
export const INDEX_STATES = ['building', 'online', 'failed', 'dropping'] as const;

export type IndexJob = {
  jobId: number;
  kind: (typeof JOB_KINDS)[number];
  indexId: number;
  generation: number;
  label: string;
  property: string;
  state: IndexJobState;
  error: string | null;
  progress: bigint | null;
};

export type IndexDescriptor = {
  label: string;
  property: string;
  indexId: number;
  generation: number;
  state: (typeof INDEX_STATES)[number];
};

export type Schema = { labels: string[]; relationshipTypes: string[]; propertyKeys: string[] };

export type IndexDdlRequest = { label: string; property: string };

/** A `u64` that travels as a decimal string, so that no reader rounds it. */
function decimal(text: string, node: Node): bigint {
  const digits = stringIn(text, node);
  if (!/^(0|[1-9][0-9]{0,19})$/.test(digits) || BigInt(digits) > U64_MAX) {
    throw new WireError('invalid-member');
  }
  return BigInt(digits);
}

const u32 = (text: string, node: Node) => Number(unsigned(text, node, U32_MAX));

export function decodeIndexJob(text: string): IndexJob {
  const names = ['job_id', 'kind', 'index_id', 'generation', 'label', 'property', 'state'];
  const members = versioned(text, ...names, 'error', 'progress');
  const at = (name: string) => member(members, name);
  // Each of these two is left out when there is nothing to say; `null` is not written.
  const error = members.get('error');
  const progress = members.get('progress');
  return {
    jobId: u32(text, at('job_id')),
    kind: known(text, at('kind'), JOB_KINDS),
    indexId: u32(text, at('index_id')),
    generation: u32(text, at('generation')),
    label: stringIn(text, at('label')),
    property: stringIn(text, at('property')),
    state: known(text, at('state'), JOB_STATES),
    error: error ? stringIn(text, error) : null,
    progress: progress ? decimal(text, progress) : null,
  };
}

function descriptorOf(text: string, node: Node): IndexDescriptor {
  const members = only(
    objectOf(text, node),
    'label',
    'property',
    'index_id',
    'generation',
    'state',
  );
  const at = (name: string) => member(members, name);
  return {
    label: stringIn(text, at('label')),
    property: stringIn(text, at('property')),
    indexId: u32(text, at('index_id')),
    generation: u32(text, at('generation')),
    state: known(text, at('state'), INDEX_STATES),
  };
}

export function decodeIndexList(text: string): IndexDescriptor[] {
  const members = versioned(text, 'indexes');
  return itemsOf(member(members, 'indexes')).map((each) => descriptorOf(text, each));
}

export function decodeSchema(text: string): Schema {
  const members = versioned(text, 'labels', 'relationship_types', 'property_keys');
  const names = (name: string) =>
    itemsOf(member(members, name)).map((each) => stringIn(text, each));
  return {
    labels: names('labels'),
    relationshipTypes: names('relationship_types'),
    propertyKeys: names('property_keys'),
  };
}

export function decodeIndexDdlRequest(text: string): IndexDdlRequest {
  const members = versioned(text, 'label', 'property');
  return {
    label: stringIn(text, member(members, 'label')),
    property: stringIn(text, member(members, 'property')),
  };
}
