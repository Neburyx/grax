import { deeper } from './cells.ts';
import { itemsOf, member, objectOf, only, stringIn, U64_MAX, unsigned } from './document.ts';
import { WireError } from './error.ts';
import type { Node } from './reader.ts';

export type PlanProfile = { rows: bigint; work: bigint; timeCoarse: string };

export type PlanNode = {
  id: bigint;
  name: string;
  args: { name: string; value: string }[];
  children: PlanNode[];
  /** Present on every operator of a profiled plan, on none of an explained one. */
  profile: PlanProfile | null;
};

/** The plan of an `EXPLAIN` or a `PROFILE`, one root per segment. */
export type Plan = { segments: PlanNode[] };

const MAX_NANOS = (1n << 128n) - 1n;

/** Total nanoseconds, a `u128` in decimal; it stays a string. */
function nanos(text: string, node: Node): string {
  const digits = stringIn(text, node);
  if (!/^(0|[1-9][0-9]{0,38})$/.test(digits) || BigInt(digits) > MAX_NANOS) {
    throw new WireError('invalid-member');
  }
  return digits;
}

function argument(text: string, node: Node) {
  const members = only(objectOf(text, node), 'name', 'value');
  return {
    name: stringIn(text, member(members, 'name')),
    value: stringIn(text, member(members, 'value')),
  };
}

function profileOf(text: string, node: Node): PlanProfile {
  const members = only(objectOf(text, node), 'rows', 'work', 'time_coarse');
  return {
    rows: unsigned(text, member(members, 'rows'), U64_MAX),
    work: unsigned(text, member(members, 'work'), U64_MAX),
    timeCoarse: nanos(text, member(members, 'time_coarse')),
  };
}

/** A root is at depth 0; the depth is taken before a child is visited, which bounds recursion. */
function planNode(text: string, node: Node, depth: number): PlanNode {
  const members = only(objectOf(text, node), 'id', 'name', 'args', 'children', 'profile');
  const profile = members.get('profile');
  return {
    id: unsigned(text, member(members, 'id'), U64_MAX),
    name: stringIn(text, member(members, 'name')),
    args: itemsOf(member(members, 'args')).map((each) => argument(text, each)),
    children: itemsOf(member(members, 'children')).map((child) =>
      planNode(text, child, deeper(depth)),
    ),
    profile: profile ? profileOf(text, profile) : null,
  };
}

const profiled = (node: PlanNode): boolean[] => [
  node.profile !== null,
  ...node.children.flatMap(profiled),
];

export function planOf(text: string, node: Node): Plan {
  const members = only(objectOf(text, node), 'segments');
  const segments = itemsOf(member(members, 'segments')).map((root) => planNode(text, root, 0));
  if (new Set(segments.flatMap(profiled)).size > 1) throw new WireError('mixed-profile');
  return { segments };
}
