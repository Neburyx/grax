/**
 * The documents sent to the server, each spelled as the canonical one. What the server would refuse
 * for its form or size is refused here, naming only the kind of fault.
 */
import { BASE64, type Cell, deeper, MAX_BYTES as MAX_CELL, RESERVED } from './cells.ts';
import { VERSION } from './document.ts';
import { WireError, type WireErrorKind } from './error.ts';
import { utf8Length } from './health.ts';

export type StatementMode = 'auto' | 'read' | 'write';

export type StatementRequest = {
  queryHandle: string;
  statement: string;
  mode: StatementMode;
  params?: Map<string, Cell>;
  requestedDeadline?: { timeoutMs: bigint } | null;
  framing?: 'json' | 'ndjson';
};

/** The server's cap on a whole request body. */
export const MAX_BODY = 4 * 1024 * 1024;
const I64 = 1n << 63n;
const SAFE = BigInt(Number.MAX_SAFE_INTEGER);
/** A number that no reader takes for an integer. */
const FLOAT = /^-?(0|[1-9][0-9]*)(?=[.eE])(\.[0-9]+)?([eE][+-]?[0-9]+)?$/;

const invalid = () => new WireError('invalid-member');
const tooLarge = () => new WireError('too-large');

/** A string as JSON. Half of a surrogate pair would be an escape that the server cannot read. */
function quoted(value: unknown, limit: number): string {
  if (typeof value !== 'string') throw invalid();
  // It takes at least a byte for each unit, so a huge one is not copied.
  if (value.length > limit) throw tooLarge();
  if (/\p{Surrogate}/u.test(value)) throw invalid();
  return JSON.stringify(value);
}

/** The order of the server's maps: by code point, not by UTF-16 unit. */
function byCodePoint(a: string, b: string): number {
  let at = 0;
  while (at < a.length && a.codePointAt(at) === b.codePointAt(at)) at++;
  return (a.codePointAt(at) ?? -1) - (b.codePointAt(at) ?? -1);
}

/**
 * The entries of a caller's map, taken once and by the iteration of `Map` itself, then ordered. It
 * stops when what was taken cannot fit the limit however short the values are.
 */
function entriesOf(map: unknown, limit: number): [string, Cell][] {
  if (!(map instanceof Map)) throw invalid();
  const taken: [string, Cell][] = [];
  // The braces, and for each entry at least `"":0` and a comma.
  let least = 1;
  for (const [name, value] of Map.prototype.entries.call(map)) {
    if (typeof name !== 'string') throw invalid();
    least += name.length + 5;
    if (least > limit) throw tooLarge();
    taken.push([name, value as Cell]);
  }
  return taken.sort(([a], [b]) => byCodePoint(a, b));
}

/** The kinds an encoder refuses with; anything else that is thrown is taken for the first. */
const REFUSALS: WireErrorKind[] = [
  'invalid-member',
  'invalid-int',
  'invalid-entity',
  'nesting-too-deep',
  'too-large',
];

/**
 * What leaves an encoder is a new error holding a kind and nothing else: a caller's object may
 * throw anything while it is read, also an error that looks like one of these.
 */
function encoding<T>(encode: () => T): T {
  try {
    return encode();
  } catch (thrown) {
    let kind: WireErrorKind | undefined;
    try {
      const said = (thrown as { kind?: unknown }).kind;
      kind = REFUSALS.find((each) => each === said);
    } catch {
      // Not even its kind can be read.
    }
    throw new WireError(kind ?? 'invalid-member');
  }
}

const TYPED: object = Object.getPrototypeOf(Uint8Array.prototype);
/** A getter of the typed arrays themselves, which no property of a caller's array stands in for. */
function slot<T>(name: PropertyKey): (array: unknown) => T {
  const get = Object.getOwnPropertyDescriptor(TYPED, name)?.get as () => T;
  return (array) => get.call(array);
}
const tagOf = slot<string | undefined>(Symbol.toStringTag);
const bufferOf = slot<ArrayBuffer>('buffer');
const offsetOf = slot<number>('byteOffset');
const lengthOf = slot<number>('byteLength');

/** A view of a caller's bytes, made from what the array is and not from what it says. */
function viewOf(value: unknown): Uint8Array {
  if (tagOf(value) !== 'Uint8Array') throw invalid();
  // Throws for an array whose buffer has shrunk from under it, which would read as empty.
  Uint8Array.prototype.keys.call(value as Uint8Array);
  return new Uint8Array(bufferOf(value), offsetOf(value), lengthOf(value));
}

function base64(bytes: Uint8Array): string {
  let text = '';
  for (let at = 0; at < bytes.length; at += 3) {
    const group = ((bytes[at] ?? 0) << 16) | ((bytes[at + 1] ?? 0) << 8) | (bytes[at + 2] ?? 0);
    const digits = Math.min(4, Math.ceil(((bytes.length - at) * 4) / 3));
    for (let digit = 0; digit < 4; digit++) {
      text += digit < digits ? BASE64.charAt((group >> (18 - 6 * digit)) & 63) : '=';
    }
  }
  return text;
}

/** One top-level cell. It stops as soon as a bound is passed, so a value without end does too. */
export function encodeCell(value: Cell): string {
  return encoding(() => cellText(value));
}

function cellText(value: Cell): string {
  const parts: string[] = [];
  let size = 0;
  const put = (text: string) => {
    size += utf8Length(text);
    if (size > MAX_CELL) throw tooLarge();
    parts.push(text);
  };
  const tagged = (tag: string, payload: () => void) => {
    put(`{"$grax":"${tag}","v":`);
    payload();
    put('}');
  };
  const text = (each: unknown) => put(quoted(each, MAX_CELL));
  const object = (entries: [string, Cell][], depth: number) => {
    put('{');
    entries.forEach(([name, value], at) => {
      if (at > 0) put(',');
      text(name);
      put(':');
      write(value, deeper(depth));
    });
    put('}');
  };
  const write = (cell: Cell, depth: number): void => {
    if (cell === null || typeof cell === 'boolean') {
      put(`${cell}`);
      return;
    }
    if (typeof cell === 'string') {
      text(cell);
      return;
    }
    if (Array.isArray(cell)) {
      put('[');
      // By index: a hole is no value, and what only the prototype holds there is a hole too.
      const { length } = cell;
      for (let at = 0; at < length; at++) {
        if (!Object.hasOwn(cell, at)) throw invalid();
        if (at > 0) put(',');
        write(cell[at] as Cell, deeper(depth));
      }
      put(']');
      return;
    }
    if (typeof cell !== 'object') throw invalid();
    switch (cell.type) {
      case 'int': {
        const { value } = cell;
        // `-0` is a safe integer to a reader, and would lose its sign.
        if (Object.is(value, -0) || (typeof value !== 'bigint' && !Number.isSafeInteger(value))) {
          throw new WireError('invalid-int');
        }
        const exact = BigInt(value);
        if (exact < -I64 || exact >= I64) throw new WireError('invalid-int');
        if (exact >= -SAFE && exact <= SAFE) put(`${exact}`);
        else tagged('int', () => put(`"${exact}"`));
        return;
      }
      case 'float': {
        const spelling = cell.text;
        if (['nan', 'inf', '-inf', '-0'].includes(spelling)) {
          tagged('f64', () => text(spelling));
          return;
        }
        if (typeof spelling !== 'string') throw invalid();
        if (spelling.length > MAX_CELL) throw tooLarge();
        const number = Number(spelling);
        const native = FLOAT.test(spelling) && Number.isFinite(number) && !Object.is(number, -0);
        if (!native) throw invalid();
        put(spelling);
        return;
      }
      case 'bytes': {
        const bytes = viewOf(cell.value);
        // Four characters for three bytes: one too long is not spelled out first.
        if (bytes.length > (MAX_CELL / 4) * 3) throw tooLarge();
        tagged('bytes', () => put(`"${base64(bytes)}"`));
        return;
      }
      case 'map': {
        const entries = entriesOf(cell.entries, MAX_CELL);
        const escaped = entries.some(([name]) => name.startsWith(RESERVED));
        const members = () => object(entries, depth);
        if (escaped) tagged('map', members);
        else members();
        return;
      }
      case 'node':
      case 'edge':
      case 'path':
        // The server's values hold no entity.
        throw new WireError('invalid-entity');
      default:
        throw invalid();
    }
  };
  write(value, 0);
  return parts.join('');
}

const HANDLE = /^[A-Za-z0-9_-]{21}[AQgw]$/;

function handle(value: unknown): string {
  if (typeof value !== 'string' || !HANDLE.test(value)) throw invalid();
  return `"${value}"`;
}

export function encodeRequestedDeadline(deadline: { timeoutMs: bigint }): string {
  return encoding(() => {
    const { timeoutMs } = deadline;
    // The server refuses a time of nothing.
    if (typeof timeoutMs !== 'bigint' || timeoutMs <= 0n || timeoutMs >= 1n << 64n) throw invalid();
    return `{"timeout_ms":${timeoutMs}}`;
  });
}

function paramsOf(params: Map<string, Cell>): string {
  let size = 0;
  const each = entriesOf(params, MAX_BODY).map(([name, value]) => {
    const written = `${quoted(name, MAX_BODY)}:${encodeCell(value)}`;
    size += utf8Length(written);
    if (size > MAX_BODY) throw tooLarge();
    return written;
  });
  return `{${each.join(',')}}`;
}

export function encodeRequest(request: StatementRequest): string {
  return encoding(() => requestText(request));
}

function requestText(request: StatementRequest): string {
  const { statement, mode, params = new Map(), requestedDeadline, framing = 'ndjson' } = request;
  if (!['auto', 'read', 'write'].includes(mode)) throw invalid();
  if (!['json', 'ndjson'].includes(framing)) throw invalid();
  // Only `null` and nothing mean no deadline: anything else is taken for one, and judged.
  const deadline = requestedDeadline == null ? 'null' : encodeRequestedDeadline(requestedDeadline);
  const body = `{"query_handle":${handle(request.queryHandle)},"requested_deadline":${deadline},"statement":${quoted(statement, MAX_BODY)},"params":${paramsOf(params)},"mode":"${mode}","framing":"${framing}","format_version":${VERSION}}`;
  if (utf8Length(body) > MAX_BODY) throw tooLarge();
  return body;
}

export function encodeCancelRequest(queryHandle: string): string {
  return `{"format_version":${VERSION},"handle":${handle(queryHandle)},"control":{"reserved":{}}}`;
}

/** A label or a property as the server takes it for an index. */
function identifier(value: unknown): string {
  if (typeof value !== 'string') throw invalid();
  // Before it is looked through.
  if (value.length > MAX_BODY) throw tooLarge();
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) throw invalid();
  return `"${value}"`;
}

export function encodeIndexDdlRequest(request: { label: string; property: string }): string {
  return encoding(() => {
    const { label, property } = request;
    const body = `{"label":${identifier(label)},"property":${identifier(property)},"format_version":${VERSION}}`;
    // Only ASCII, so a unit is a byte.
    if (body.length > MAX_BODY) throw tooLarge();
    return body;
  });
}
