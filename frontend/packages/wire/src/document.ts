import { type Members, membersOf } from './cells.ts';
import { WireError } from './error.ts';
import { type Node, readDocument, stringOf } from './reader.ts';

/** The one wire version that is read. */
export const VERSION = 3n;
export const U32_MAX = (1n << 32n) - 1n;
export const U64_MAX = (1n << 64n) - 1n;

const invalid = () => new WireError('invalid-member');

/** The members of an object; a name may come once. */
export function objectOf(text: string, node: Node): Members {
  if (node.kind !== 'object') throw invalid();
  return membersOf(text, node);
}

/** Refuses members that the object does not list. */
export function only(members: Members, ...names: string[]): Members {
  for (const name of members.keys()) {
    if (!names.includes(name)) throw new WireError('unknown-member');
  }
  return members;
}

export function member(members: Members, name: string): Node {
  const node = members.get(name);
  if (!node) throw new WireError('missing-member');
  return node;
}

export function itemsOf(node: Node): Node[] {
  if (node.kind !== 'array') throw invalid();
  return node.items;
}

export function stringIn(text: string, node: Node): string {
  if (node.kind !== 'string') throw invalid();
  return stringOf(text, node);
}

export function booleanIn(node: Node): boolean {
  if (node.kind !== 'true' && node.kind !== 'false') throw invalid();
  return node.kind === 'true';
}

/** An unsigned integer up to `max`, written as digits only. It never passes through a double. */
export function unsigned(text: string, node: Node, max: bigint): bigint {
  const lexeme = node.kind === 'number' ? text.slice(node.start, node.end) : '';
  // No `u64` has more than 20 digits; `BigInt` is slow on a long text.
  if (!/^(0|[1-9][0-9]{0,19})$/.test(lexeme) || BigInt(lexeme) > max) throw invalid();
  return BigInt(lexeme);
}

/**
 * The one member of a name, however it is spelled, found before the other members are judged.
 */
export function soleMember(text: string, node: Node, name: string): Node {
  if (node.kind !== 'object') throw invalid();
  const [first, second] = node.members.filter(([key]) => stringOf(text, key) === name);
  if (!first) throw new WireError('missing-member');
  if (second) throw new WireError('duplicate-key');
  return first[1];
}

/**
 * Judges the version before anything else about the document: only the members of that name are
 * looked at, so another version is reported as one whatever else the document holds.
 */
export function checkVersion(text: string, node: Node): void {
  const version = soleMember(text, node, 'format_version');
  if (unsigned(text, version, U32_MAX) !== VERSION) throw new WireError('version-mismatch');
}

/** The members of a versioned document: its version first, then no member that is not listed. */
export function versioned(text: string, ...names: string[]): Members {
  const root = readDocument(text);
  checkVersion(text, root);
  return only(objectOf(text, root), 'format_version', ...names);
}

/** A name from a closed list, written as a string. */
export function known<T extends string>(text: string, node: Node, names: readonly T[]): T {
  const written = stringIn(text, node);
  const name = names.find((each) => each === written);
  if (name === undefined) throw invalid();
  return name;
}
