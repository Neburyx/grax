import { WireError, type WireErrorKind } from './error.ts';
import { isSpace, type Node, readDocument, stringOf } from './reader.ts';

/** One result value, as plain data that can be cloned between threads. */
export type Cell =
  | null
  | boolean
  | string
  | { type: 'int'; value: number | bigint }
  /** The spelling: a JSON number, or `nan`, `inf`, `-inf` or `-0`. */
  | { type: 'float'; text: string }
  | { type: 'bytes'; value: Uint8Array }
  | Cell[]
  | { type: 'map'; entries: Map<string, Cell> };

/** The largest accepted encoding of one top-level cell, in UTF-8 bytes. */
const MAX_BYTES = 1 << 20;
/** The deepest accepted level; the top-level cell is depth 0. */
const MAX_DEPTH = 64;
const RESERVED = '$grax';
const I64 = 1n << 63n;
const BASE64 = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';

type Members = Map<string, Node>;

const refuse = (kind: WireErrorKind) => new WireError(kind);

/** Whether `text[start, end)` takes more than the limit as UTF-8. */
function tooLarge(text: string, start: number, end: number): boolean {
  // One UTF-16 unit is one to three bytes, so the length alone often decides.
  if (end - start > MAX_BYTES) return true;
  if ((end - start) * 3 <= MAX_BYTES) return false;
  let bytes = 0;
  for (let at = start; at < end; at++) {
    const unit = text.charCodeAt(at);
    // Each half of a surrogate pair counts for two of its four bytes.
    bytes += unit < 0x80 ? 1 : unit < 0x800 || (unit >= 0xd800 && unit < 0xe000) ? 2 : 3;
  }
  return bytes > MAX_BYTES;
}

/** STANDARD base64 with padding; the unused bits of the last character must be zero. */
function base64(text: string): Uint8Array {
  const padding = text.endsWith('==') ? 2 : text.endsWith('=') ? 1 : 0;
  if (text.length % 4 !== 0) throw refuse('invalid-base64');
  const bytes = new Uint8Array((text.length / 4) * 3 - padding);
  let pending = 0;
  let bits = 0;
  let next = 0;
  for (let at = 0; at < text.length - padding; at++) {
    const digit = BASE64.indexOf(text.charAt(at));
    if (digit < 0) throw refuse('invalid-base64');
    pending = ((pending << 6) | digit) & 0xfff;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      bytes[next++] = (pending >> bits) & 0xff;
    }
  }
  if ((pending & ((1 << bits) - 1)) !== 0) throw refuse('invalid-base64');
  return bytes;
}

/** A JSON number without an envelope: a safe integer, or a float that is not negative zero. */
function number(lexeme: string): Cell {
  const value = Number(lexeme);
  const integer = !/[.eE]/.test(lexeme);
  // Out of range for any reader: the server's calls it a syntax error.
  if (!integer && !Number.isFinite(value)) throw refuse('syntax');
  if (integer && !Number.isSafeInteger(value)) throw refuse('invalid-int');
  if (Object.is(value, -0)) throw refuse('invalid-envelope');
  return integer ? { type: 'int', value } : { type: 'float', text: lexeme };
}

/** Only integers that a JSON number cannot carry, within `i64`, spelled one way. */
function taggedInt(digits: string): Cell {
  // The length is bounded before `BigInt`, which is slow on a megabyte of digits.
  if (digits.length > 20 || !/^-?[1-9][0-9]*$/.test(digits)) throw refuse('invalid-int');
  const value = BigInt(digits);
  const safe = BigInt(Number.MAX_SAFE_INTEGER);
  if (value < -I64 || value >= I64 || (value >= -safe && value <= safe)) {
    throw refuse('invalid-int');
  }
  return { type: 'int', value };
}

/** The members of an object by name; a name may come once, however it is spelled. */
function membersOf(text: string, node: Extract<Node, { kind: 'object' }>): Members {
  const members: Members = new Map();
  for (const [key, value] of node.members) {
    const name = stringOf(text, key);
    if (members.has(name)) throw refuse('duplicate-key');
    members.set(name, value);
  }
  return members;
}

const isReserved = (members: Members) =>
  [...members.keys()].some((key) => key.startsWith(RESERVED));

/** The depth of a child, taken before the child is visited. */
function deeper(depth: number): number {
  if (depth >= MAX_DEPTH) throw refuse('nesting-too-deep');
  return depth + 1;
}

function map(text: string, members: Members, depth: number): Cell {
  const entries = new Map<string, Cell>();
  for (const [key, value] of members) entries.set(key, cell(text, value, deeper(depth)));
  return { type: 'map', entries };
}

/** A `$grax` object: exactly a known tag and its payload. */
function envelope(text: string, members: Members, depth: number): Cell {
  const tag = members.get(RESERVED);
  const payload = members.get('v');
  if (members.size !== 2 || tag?.kind !== 'string' || !payload) throw refuse('invalid-envelope');
  const string = () => {
    if (payload.kind !== 'string') throw refuse('invalid-envelope');
    return stringOf(text, payload);
  };
  // The tag decides before the payload is looked at.
  switch (stringOf(text, tag)) {
    case 'int':
      return taggedInt(string());
    case 'f64': {
      const spelling = string();
      if (!['nan', 'inf', '-inf', '-0'].includes(spelling)) throw refuse('invalid-envelope');
      return { type: 'float', text: spelling };
    }
    case 'bytes':
      return { type: 'bytes', value: base64(string()) };
    case 'map': {
      if (payload.kind !== 'object') throw refuse('invalid-envelope');
      const escaped = membersOf(text, payload);
      // A map with no reserved key has a native form.
      if (!isReserved(escaped)) throw refuse('invalid-envelope');
      return map(text, escaped, depth);
    }
    default:
      throw refuse('unknown-tag');
  }
}

function cell(text: string, node: Node, depth: number): Cell {
  switch (node.kind) {
    case 'null':
      return null;
    case 'true':
    case 'false':
      return node.kind === 'true';
    case 'number':
      return number(text.slice(node.start, node.end));
    case 'string':
      return stringOf(text, node);
    case 'array':
      return node.items.map((item) => cell(text, item, deeper(depth)));
    case 'object': {
      const members = membersOf(text, node);
      if (members.has(RESERVED)) return envelope(text, members, depth);
      if (isReserved(members)) throw refuse('map-escape-required');
      return map(text, members, depth);
    }
  }
}

/** Decodes one top-level cell, strictly. The limit is checked before anything is built. */
export function decodeCell(text: string): Cell {
  let start = 0;
  let end = text.length;
  while (isSpace(text[start])) start++;
  while (end > start && isSpace(text[end - 1])) end--;
  if (tooLarge(text, start, end)) throw refuse('too-large');
  return cell(text, readDocument(text), 0);
}
